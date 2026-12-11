"""时序存储引擎：归一身份、原子批写、序号墓碑、只读快照、压实与恢复装载。

可见性模型（MVCC + 序号守卫）
----------------------------
* 每个被接受的写批/墓碑事务获得全局单调递增 ``seq``；被整批拒收的冲突
  不分配 seq、不写 WAL，因此序号不上升。
* 同一 ``(series_uid, ts_ms)`` 保留全部版本 ``PointVersion(seq)``。
* 墓碑 ``T(seq=t)`` 只屏蔽满足标签/闭区间且 ``point.seq < t`` 的点；
  ``seq >= t`` 的点（例如墓碑之后同毫秒补写的新值）不受影响。
* 快照固定边界 ``snapshot.seq``：查询只看 ``seq <= s`` 的点与墓碑，
  所以墓碑之后才打开... 更准确地说，创建于墓碑之前的旧快照永远读原值。
* 压实写出检查点时，只有当墓碑 ``t <= 最早在用快照 seq`` 才物理丢弃其
  屏蔽的旧版本并剔除空序列；旧段仅在没有快照 pin（硬链接/清单）时删除，
  关闭快照并再次压实后才真正删掉退位段。
"""
from __future__ import annotations

import json
import os
import shutil
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from . import codec as C
from .errors import BadRequest, ConflictError, LockConflict, NotFound
from .model import (
    INT64_MAX, INT64_MIN, Matcher, canonical_labels_json, matchers_from_request,
    metric_from_request, normalize_labels, normalize_lock_id, normalize_lock_range,
    normalize_metric, normalize_range, normalize_value, point_matches, series_uid,
    ts_in_closed_range, uid_hex,
)


def _matches_identity(rec, metric: str, labels: dict[str, str]) -> bool:
    """墓碑/保留锁候选桶：只按指标与标签条件判定（不看时间）。"""
    if rec.metric is not None and metric != rec.metric:
        return False
    return all(m.matches(labels) for m in rec.matchers)


def _truthy(v) -> bool:
    if isinstance(v, str):
        return v.strip().lower() in ("1", "true", "yes", "on", "all")
    return bool(v)
from .recovery import DiskLock, Layout, atomic_write_json, repair_disk


@dataclass
class PointVersion:
    uid: bytes
    ts: int
    value: float
    seq: int
    tx_id: int


@dataclass
class TombRecord:
    seq: int
    tx_id: int
    metric: str | None
    matchers: list[Matcher]
    t_from: int | None
    t_to: int | None
    # 建墓碑时与之重叠、因而把它“暂缓”的在用保留锁（锁序号更早且当时未解除）。
    # 该关系只由序号决定，恢复时可按序号重放精确重建；建锁**不会**事后加入，
    # 因此建锁绝不复活已被墓碑删掉的点。
    defer_locks: list["LockRecord"] = field(default_factory=list)

    def spec(self) -> dict:
        return {
            "metric": self.metric,
            "matchers": [m.to_dict() for m in self.matchers],
            "from": self.t_from,
            "to": self.t_to,
        }

    def hits(self, metric: str, labels: dict[str, str], ts: int) -> bool:
        if self.metric is not None and metric != self.metric:
            return False
        for m in self.matchers:
            if not m.matches(labels):
                return False
        return ts_in_closed_range(ts, self.t_from, self.t_to)

    def effective_seq(self) -> int | None:
        """墓碑完全生效的序号；``None`` 表示仍有暂缓锁未解除。"""
        if not self.defer_locks:
            return self.seq
        release_seqs: list[int] = []
        for lk in self.defer_locks:
            if lk.release_seq is None:
                return None
            release_seqs.append(int(lk.release_seq))
        return max([self.seq, *release_seqs])

    def dormant_locks(self, boundary: int | None) -> list["LockRecord"]:
        """在给定视图（None=头视图）内仍处于“在用”态、从而暂缓本墓碑的锁。"""
        if boundary is None:
            return [lk for lk in self.defer_locks if lk.release_seq is None]
        return [lk for lk in self.defer_locks
                if lk.release_seq is None or lk.release_seq > boundary]


@dataclass
class SeriesRecord:
    uid: bytes
    metric: str
    labels: dict[str, str]


@dataclass
class LockRecord:
    """取证保留锁：锁号 + 可选指标/标签条件 + 有限毫秒闭区间。

    * ``seq`` 为建锁事务的全局序号（也是锁进入生效态的门槛）；
    * ``released``/``release_seq`` 记录解除事务；``release_seq`` 同时用于
      压实闸门（语义与墓碑一致：``release_seq <= 最早在用快照 seq`` 才能物理清理）；
    * 同一锁号可再次创建（历史记录保留，供旧快照/序号判定）；
      同一锁号**同时只允许一个**未解除实例。
    """

    seq: int
    tx_id: int
    lock_id: str
    metric: str | None
    matchers: list[Matcher]
    t_from: int
    t_to: int
    released: bool = False
    release_seq: int | None = None
    release_tx_id: int | None = None
    # 运行期索引：该锁身份命中的序列 UID（不落盘，装载/建锁时重建），
    # 让解锁读数只扫描相关序列，不随全库规模或已解除锁历史增长。
    series_uids: list[bytes] = field(default_factory=list)

    def spec(self) -> dict:
        return {
            "metric": self.metric,
            "matchers": [m.to_dict() for m in self.matchers],
            "from": self.t_from,
            "to": self.t_to,
        }

    def covers(self, t_from: int, t_to: int) -> bool:
        """本锁闭区间是否覆盖 [t_from, t_to]（用于拒绝宽范围墓碑）。"""
        return self.t_from <= t_from and t_to <= self.t_to

    def hits(self, metric: str, labels: dict[str, str], ts: int) -> bool:
        if self.metric is not None and metric != self.metric:
            return False
        for m in self.matchers:
            if not m.matches(labels):
                return False
        return ts_in_closed_range(ts, self.t_from, self.t_to)

    def masks(self, metric: str, labels: dict[str, str], ts: int) -> bool:
        """已解除的锁不再屏蔽新墓碑。"""
        return not self.released and self.hits(metric, labels, ts)

    def to_dict(self, *, include_released: bool = True) -> dict:
        d = {
            "lock_id": self.lock_id,
            "seq": self.seq,
            "tx_id": self.tx_id,
            "metric": self.metric,
            "matchers": [m.to_dict() for m in self.matchers],
            "from": self.t_from,
            "to": self.t_to,
            "closed_interval": True,
            "active": not self.released,
        }
        if include_released:
            d["release_seq"] = self.release_seq
            d["release_tx_id"] = self.release_tx_id
        return d


@dataclass
class Snapshot:
    id: str
    seq: int
    created_ms: int
    dir: Path
    pin_dir: Path
    files: list[str]
    name: str | None = None

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "seq": self.seq,
            "created_at_ms": self.created_ms,
            "pinned_files": list(self.files),
            "pin_file_count": len(self.files),
        }


class Engine:
    def __init__(self, root: str | os.PathLike):
        self.layout = Layout.for_root(root)
        self.layout.ensure_dirs()
        self._mu = threading.RLock()
        self._compact_lock = threading.Lock()
        self._lock: DiskLock | None = None

        self.series: dict[bytes, SeriesRecord] = {}
        self.key_index: dict[tuple[str, tuple[tuple[str, str], ...]], bytes] = {}
        self.points: dict[bytes, dict[int, list[PointVersion]]] = {}
        self.tombs: list[TombRecord] = []
        self.locks: list[LockRecord] = []
        self.snapshots: dict[str, Snapshot] = {}

        # 屏蔽索引：只把命中某序列的墓碑放进该序列的桶，避免查询无关序列时
        # 扫描全部历史墓碑/已解除锁（历史已解除锁数量增长不影响无关读写）。
        self._mask_index: dict[bytes, dict] = {}
        self._active_locks: list[LockRecord] = []
        self._active_lock_ids: dict[str, LockRecord] = {}

        self.next_seq = 1
        self.next_tx = 1
        self.file_gen = 0
        self.recovery_report: dict | None = None
        self._closed = False

    # ------------------------------------------------------------------ open
    @classmethod
    def open(cls, root: str | os.PathLike) -> "Engine":
        eng = cls(root)
        eng._lock = DiskLock(eng.layout).acquire(blocking=True)
        try:
            report = repair_disk(root)
        except Exception:
            eng._lock.release()
            eng._lock = None
            raise
        eng.recovery_report = {k: v for k, v in report.items() if not k.startswith("_")}
        bundle = report["_bundle"]

        state = eng._read_state_json()
        eng.file_gen = int(state.get("file_gen", 0) or 0)
        eng.file_gen = max(eng.file_gen, eng._max_file_gen_on_disk())

        # 1) 最新完整检查点作为基底（可能已按压实闸门裁剪）
        base_seq = 0
        cp = bundle.get("checkpoint")
        if cp is not None and getattr(cp, "complete", False):
            eng._load_checkpoint(cp)
            base_seq = cp.seq

        # 2) 重放 WAL/段中 seq 晚于检查点的已提交事务；按 seq 排序以纠正乱序提交
        txns = [t for t in bundle["txns"]
                if t.committed and t.seq is not None and t.seq > base_seq]
        txns.sort(key=lambda t: t.seq)
        max_seq = base_seq
        max_tx = max((t.tx_id for t in bundle["txns"]), default=0)
        for tx in txns:
            max_seq = max(max_seq, tx.seq)
            # 同一目录事务内先建锁后解除（或反之）按记录顺序应用
            for rec in tx.records:
                kind = rec.get("_kind")
                if kind == "sample":
                    eng._apply_sample(rec["metric"], json.loads(rec["labels_json"]),
                                      rec["ts"], rec["value"], tx.seq, tx.tx_id)
                elif kind == "tombstone":
                    eng._apply_tomb_spec(rec, tx.seq, tx.tx_id)
                elif kind == "lock":
                    eng._apply_lock_spec(rec, tx.seq, tx.tx_id)
                elif kind == "unlock":
                    eng._apply_unlock_spec(rec["lock_id"], tx.seq, tx.tx_id)

        eng.tombs.sort(key=lambda t: t.seq)
        eng.locks.sort(key=lambda l: l.seq)
        eng._rebuild_mask_index_locked()
        eng._link_tombs_to_locks()
        eng.next_seq = max_seq + 1
        eng.next_tx = max(max_tx + 1, 1)
        eng._persist_state()

        # 3) 恢复持久化的只读快照（清单 + pin 硬链接）
        eng._load_snapshot_manifests()
        return eng

    def close(self) -> None:
        with self._mu:
            if self._closed:
                return
            self._closed = True
        if self._lock is not None:
            self._lock.release()
            self._lock = None

    def __enter__(self) -> "Engine":
        return self

    def __exit__(self, *exc):
        self.close()

    def _read_state_json(self) -> dict:
        try:
            with open(self.layout.state_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return {}

    def _persist_state(self) -> None:
        atomic_write_json(self.layout.state_path, {
            "schema_version": 1,
            "next_seq": self.next_seq,
            "next_tx_id": self.next_tx,
            "file_gen": self.file_gen,
        })

    def _max_file_gen_on_disk(self) -> int:
        mx = 0
        if not self.layout.segments_dir.exists():
            return 0
        for p in self.layout.segments_dir.glob("*.dat"):
            stem = p.name.split("-", 1)
            if p.name.startswith(("seg-", "cp-")) and len(stem) == 2:
                num = stem[1].split("-", 1)[0]
                if num.isdigit():
                    mx = max(mx, int(num))
        return mx

    def _next_file_gen(self) -> int:
        self.file_gen += 1
        return self.file_gen

    def _load_checkpoint(self, cp) -> None:
        for sr in cp.series:
            labels = normalize_labels(json.loads(sr["labels_json"]))
            uid = series_uid(sr["metric"], labels)  # 以归一身份为准
            rec = SeriesRecord(uid=uid, metric=sr["metric"], labels=labels)
            self.series[uid] = rec
            self.key_index[(sr["metric"], tuple(sorted(labels.items())))] = uid
        for p in cp.points:
            uid = p["uid"]
            # 检查点 UID 与重算不一致时以身份重算结果兜底（通常一致）
            sr = self.series.get(uid)
            if sr is None:
                continue
            self.points.setdefault(uid, {}).setdefault(p["ts"], []).append(
                PointVersion(uid=uid, ts=p["ts"], value=float(p["value"]),
                             seq=p["seq"], tx_id=0))
        for t in cp.tombs:
            spec = t["spec"]
            matchers = [Matcher(m["key"], m.get("op", "="), str(m["value"]))
                        for m in spec.get("matchers", [])]
            self.tombs.append(TombRecord(
                seq=t["seq"], tx_id=0, metric=spec.get("metric"),
                matchers=matchers, t_from=spec.get("from"), t_to=spec.get("to")))
        for lk in cp.locks:
            spec = lk["spec"]
            matchers = [Matcher(m["key"], m.get("op", "="), str(m["value"]))
                        for m in spec.get("matchers", [])]
            self.locks.append(LockRecord(
                seq=lk["seq"], tx_id=0, lock_id=lk["lock_id"],
                metric=spec.get("metric"), matchers=matchers,
                t_from=spec.get("from"), t_to=spec.get("to"),
                released=bool(lk.get("released")),
                release_seq=lk.get("release_seq"),
                release_tx_id=0 if lk.get("released") else None))

    def _load_snapshot_manifests(self) -> None:
        if not self.layout.snapshots_dir.exists():
            return
        for mf in sorted(self.layout.snapshots_dir.glob("*/snapshot.json")):
            try:
                data = json.loads(mf.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            sid = data["id"]
            sdir = mf.parent
            self.snapshots[sid] = Snapshot(
                id=sid, seq=int(data["seq"]), created_ms=int(data.get("created_ms", 0)),
                dir=sdir, pin_dir=sdir / "pin", files=list(data.get("files", [])),
                name=data.get("name"),
            )

    # ------------------------------------------------------------- state ops
    def _register_series_locked(self, metric: str, labels: dict[str, str]) -> bytes:
        key = (metric, tuple(sorted(labels.items())))
        uid = self.key_index.get(key)
        if uid is None:
            uid = series_uid(metric, labels)
            self.key_index[key] = uid
            self.series[uid] = SeriesRecord(uid=uid, metric=metric, labels=dict(labels))
            self.points.setdefault(uid, {})
            self._index_series_locked(uid)
        return uid

    def _index_series_locked(self, uid: bytes) -> None:
        """把已存在的墓碑/保留锁按该序列归桶（屏蔽索引构建）。

        桶只按“指标 + 标签条件”筛选；时间闭区间在逐点可见性判定时再比较。
        """
        sr = self.series.get(uid)
        if sr is None:
            return
        self._mask_index[uid] = {
            "tombs": [t for t in self.tombs
                      if _matches_identity(t, sr.metric, sr.labels)],
        }
        for lk in self.locks:
            if not _matches_identity(lk, sr.metric, sr.labels):
                continue
            if uid not in lk.series_uids:
                lk.series_uids.append(uid)

    def _rebuild_mask_index_locked(self) -> None:
        self._mask_index = {}
        self._active_locks = [lk for lk in self.locks if lk.release_seq is None]
        self._active_lock_ids = {lk.lock_id: lk for lk in self._active_locks}
        for lk in self.locks:
            lk.series_uids = []
        for uid in self.series:
            self._index_series_locked(uid)

    def _link_tombs_to_locks(self) -> None:
        """恢复装载后按序号重建“墓碑 <-> 重叠保留锁”的暂缓关系。

        与在线路径一致：只关联**建墓碑时已存在且仍在用**的重叠锁
        （锁序号更早，且解除序号不早于墓碑序号）。
        """
        for tomb in self.tombs:
            tomb.defer_locks = self._deferring_locks_for(tomb)

    def _index_tomb_locked(self, tomb: TombRecord) -> None:
        for uid, sr in self.series.items():
            if _matches_identity(tomb, sr.metric, sr.labels):
                bucket = self._mask_index.setdefault(uid, {"tombs": []})
                bucket["tombs"].append(tomb)

    def _index_lock_locked(self, lock: LockRecord) -> None:
        self._active_locks.append(lock)
        self._active_lock_ids[lock.lock_id] = lock
        for uid, sr in self.series.items():
            if _matches_identity(lock, sr.metric, sr.labels):
                if uid not in lock.series_uids:
                    lock.series_uids.append(uid)

    def _unindex_lock_locked(self, lock: LockRecord) -> None:
        if self._active_lock_ids.get(lock.lock_id) is lock:
            self._active_lock_ids.pop(lock.lock_id, None)
        self._active_locks = [lk for lk in self._active_locks if lk is not lock]

    @staticmethod
    def _ranges_overlap(a: tuple[int | None, int | None],
                        b: tuple[int | None, int | None]) -> bool:
        """两个闭区间是否有交集（from/to 可为无限端）。"""
        a_lo = a[0] if a[0] is not None else INT64_MIN
        a_hi = a[1] if a[1] is not None else INT64_MAX
        b_lo = b[0] if b[0] is not None else INT64_MIN
        b_hi = b[1] if b[1] is not None else INT64_MAX
        return a_lo <= b_hi and b_lo <= a_hi

    def _tomb_overlaps_lock(self, spec: dict, lock: LockRecord) -> bool:
        """墓碑（请求条件）是否可能屏蔽该保留锁区间内的任何点。

        保守策略：只要不能证明“绝对不相交”就视为重叠（宁可暂缓墓碑，
        也不能在证据受护期间误删）。可证明不相交的情形：
        * 时间闭区间无交集；
        * 双方都限定了不同指标；
        * 双方对同一标签给出互斥的 ``=``/``!=`` 条件。
        """
        spec_range = (spec.get("from"), spec.get("to"))
        if not self._ranges_overlap(spec_range, (lock.t_from, lock.t_to)):
            return False
        if spec.get("metric") is not None and lock.metric is not None \
                and spec["metric"] != lock.metric:
            return False
        for m in spec.get("matchers", []):
            if isinstance(m, dict):
                m = Matcher(m["key"], m.get("op", "="), str(m["value"]))
            for lm in lock.matchers:
                if lm.key != m.key:
                    continue
                if (m.op == "=" and lm.op == "=" and lm.value != m.value) \
                        or (m.op == "=" and lm.op == "!=" and lm.value == m.value) \
                        or (m.op == "!=" and lm.op == "=" and lm.value == m.value):
                    return False
        return True

    def _head_seq_locked(self) -> int:
        return self.next_seq - 1

    def _visible_point_locked(self, uid: bytes, ts: int,
                              boundary: int | None) -> PointVersion | None:
        """返回某 (序列,毫秒) 在边界视图下当前可见的最新版本。"""
        versions = self.points.get(uid, {}).get(ts)
        if not versions:
            return None
        sr = self.series.get(uid)
        metric = sr.metric if sr else None
        labels = sr.labels if sr else {}
        # 只检查命中该序列身份的墓碑桶；与无关序列的历史墓碑数量无关。
        # 保留锁的保护仅针对“被该锁暂缓”的墓碑——建锁不会让更早、
        # 已经生效的墓碑复活。
        candidates = self._mask_index.get(uid, {}).get("tombs", [])
        for p in sorted(versions, key=lambda x: x.seq, reverse=True):
            if boundary is not None and p.seq > boundary:
                continue
            masked = False
            for t in candidates:
                if boundary is not None and t.seq > boundary:
                    continue
                if not t.hits(metric or "", labels, ts):
                    continue
                dormant = t.dormant_locks(boundary)
                if dormant and any(lk.hits(metric or "", labels, ts)
                                   for lk in dormant):
                    continue  # 受护点：暂缓墓碑在该视图内不屏蔽证据
                # 生效序号：重叠锁全解后取各解除序号最大值（锁持有期间写入的
                # 同毫秒点也随之被墓碑语义覆盖）；未解者不抬高该点守卫。
                guard = t.seq
                for lk in t.defer_locks:
                    if lk.release_seq is None:
                        continue
                    if boundary is not None and lk.release_seq > boundary:
                        continue
                    guard = max(guard, int(lk.release_seq))
                if p.seq >= guard:
                    continue  # 序号守卫：墓碑只屏蔽更早序号的命中点
                masked = True
                break
            if not masked:
                return p
        return None

    def _lock_uids_locked(self, lock: LockRecord) -> list[bytes]:
        """锁身份命中的序列（运行期索引；恢复/装载后按需重建）。"""
        if lock.series_uids:
            return lock.series_uids
        for uid, sr in self.series.items():
            if _matches_identity(lock, sr.metric, sr.labels):
                lock.series_uids.append(uid)
        return lock.series_uids

    def _append_wal(self, blob: bytes) -> None:
        self.layout.wal_dir.mkdir(parents=True, exist_ok=True)
        with open(self.layout.wal_path, "ab") as f:
            f.write(blob)
            f.flush()
            os.fsync(f.fileno())

    # --------------------------------------------------------------- writes
    def parse_sample_input(self, raw: dict) -> dict:
        if not isinstance(raw, dict):
            raise BadRequest("每个样本必须是对象")
        metric = normalize_metric(raw.get("metric"))
        labels = normalize_labels(raw.get("labels"))
        ts = self._parse_ts_required(raw.get("ts"), raw.get("timestamp"))
        value = normalize_value(raw.get("value"))
        return {"metric": metric, "labels": labels, "ts": ts, "value": value}

    @staticmethod
    def _parse_ts_required(v, alt=None) -> int:
        if v is None:
            v = alt
        if v is None:
            raise BadRequest("样本缺少 ts（毫秒时间戳）")
        if isinstance(v, bool):
            raise BadRequest("ts 必须是毫秒整数")
        if isinstance(v, int):
            return v
        if isinstance(v, float) and v.is_integer():
            return int(v)
        s = str(v).strip()
        try:
            return int(s)
        except ValueError:
            try:
                return int(float(s))
            except ValueError:
                raise BadRequest(f"ts 必须是毫秒整数，收到 {v!r}")

    def write_samples(self, raw_samples: list) -> dict:
        if not isinstance(raw_samples, list) or not raw_samples:
            raise BadRequest("samples 必须是非空数组")
        parsed = [self.parse_sample_input(s) for s in raw_samples]

        with self._mu:
            # 批内同键去重/自相矛盾检查（不产生任何副作用）
            unique: dict[tuple[bytes, int], dict] = {}
            batch_dupes = 0
            for s in parsed:
                uid = series_uid(s["metric"], s["labels"])
                key = (uid, s["ts"])
                if key in unique:
                    prev = unique[key]
                    if prev["value"] != s["value"]:
                        raise ConflictError(
                            f"同一批内 {s['metric']} {s['labels']}@{s['ts']} 出现不同值",
                            details={"conflicts": [{
                                "metric": s["metric"], "labels": s["labels"],
                                "ts": s["ts"], "incoming": s["value"],
                                "existing_in_batch": prev["value"]}],
                                "seq_bumped": False},
                        )
                    batch_dupes += 1
                    continue
                s["uid"] = uid
                unique[key] = s

            # 与“当前可见值”裁决：异值整批拒收，不分配 seq
            conflicts: list[dict] = []
            new_records: list[dict] = []
            idempotent_dupes = 0
            for s in unique.values():
                vis = self._visible_point_locked(s["uid"], s["ts"], None)
                if vis is not None:
                    if vis.value == s["value"]:
                        idempotent_dupes += 1
                        continue
                    sr = self.series.get(s["uid"])
                    conflicts.append({
                        "metric": s["metric"],
                        "labels": s["labels"],
                        "ts": s["ts"],
                        "current_value": vis.value,
                        "current_seq": vis.seq,
                        "incoming_value": s["value"],
                    })
                    continue
                new_records.append(s)

            if conflicts:
                raise ConflictError(
                    f"同序列同毫秒存在与当前可见值不同的样本（{len(conflicts)} 处冲突），"
                    "整批拒收且未分配序号",
                    details={"conflicts": conflicts, "seq_bumped": False,
                             "note": "若旧值已被序号墓碑屏蔽，同毫秒补写新值不受此限"},
                )

            total_dupes = batch_dupes + idempotent_dupes
            if not new_records:
                return {"ok": True, "accepted": 0, "duplicates": len(parsed),
                        "batch_duplicates": batch_dupes,
                        "idempotent_duplicates": idempotent_dupes,
                        "idempotent": True, "tx_id": None, "seq": None,
                        "head_seq": self._head_seq_locked()}

            seq = self.next_seq
            tx_id = self.next_tx
            frames = [C.encode_frame(C.F_BEGIN, C.begin_payload(tx_id))]
            for s in new_records:
                frames.append(C.encode_frame(
                    C.F_SAMPLE,
                    C.sample_payload(tx_id, s["uid"], s["ts"], s["value"],
                                      s["metric"], canonical_labels_json(s["labels"]))))
            frames.append(C.encode_frame(C.F_COMMIT,
                                          C.commit_payload(tx_id, seq, C.KIND_WRITE)))
            # 先落 WAL（提交点），再改内存
            self._append_wal(b"".join(frames))

            for s in new_records:
                self._register_series_locked(s["metric"], s["labels"])
                self.points.setdefault(s["uid"], {}).setdefault(s["ts"], []).append(
                    PointVersion(uid=s["uid"], ts=s["ts"], value=s["value"],
                                 seq=seq, tx_id=tx_id))
            self.next_seq += 1
            self.next_tx += 1
            self._persist_state()
            return {"ok": True, "accepted": len(new_records),
                    "duplicates": total_dupes,
                    "batch_duplicates": batch_dupes,
                    "idempotent_duplicates": idempotent_dupes,
                    "idempotent": False, "tx_id": tx_id, "seq": seq,
                    "head_seq": self._head_seq_locked()}

    def write_tombstone(self, body: dict) -> dict:
        if not isinstance(body, dict):
            raise BadRequest("墓碑请求必须是对象")
        metric = metric_from_request(body)
        matchers = matchers_from_request(body)
        t_from, t_to = normalize_range(body)
        spec = {"metric": metric,
                "matchers": [m.to_dict() for m in matchers],
                "from": t_from, "to": t_to}

        with self._mu:
            # 命中的在用保留锁：墓碑与之重叠时先“暂缓”，受护点不被即时屏蔽。
            # 只扫描在用锁，已解除的历史锁不影响写入成本。
            defer_locks = [lk for lk in self._active_locks
                           if self._tomb_overlaps_lock(spec, lk)]

            # 命中统计（提交前的可见性）
            matched_versions = 0
            visible_hidden = 0
            deferred_visible = 0
            for uid, sr in self.series.items():
                if not point_matches(sr.metric, sr.labels, spec):
                    continue
                for ts, vers in self.points.get(uid, {}).items():
                    if not ts_in_closed_range(ts, t_from, t_to):
                        continue
                    for p in vers:
                        matched_versions += 1
                    vis = self._visible_point_locked(uid, ts, None)
                    if vis is not None and vis.seq < self.next_seq:
                        if defer_locks and any(
                                lk.hits(sr.metric, sr.labels, ts)
                                for lk in defer_locks):
                            # 该点落在暂缓锁区间内 -> 本次不屏蔽，计入“暂缓”
                            deferred_visible += 1
                            continue
                        visible_hidden += 1

            seq = self.next_seq
            tx_id = self.next_tx
            frames = [C.encode_frame(C.F_BEGIN, C.begin_payload(tx_id)),
                      C.encode_frame(C.F_TOMBSTONE, C.tombstone_payload(tx_id, spec)),
                      C.encode_frame(C.F_COMMIT,
                                     C.commit_payload(tx_id, seq, C.KIND_TOMBSTONE))]
            self._append_wal(b"".join(frames))

            rec = TombRecord(seq=seq, tx_id=tx_id, metric=metric,
                              matchers=matchers, t_from=t_from, t_to=t_to,
                              defer_locks=defer_locks)
            self.tombs.append(rec)
            self._index_tomb_locked(rec)
            self.next_seq += 1
            self.next_tx += 1
            self._persist_state()
            return {"ok": True,
                    "tombstone": {"id": f"T{seq}", "seq": seq, "tx_id": tx_id,
                                  "metric": metric,
                                  "matchers": [m.to_dict() for m in matchers],
                                  "from": t_from, "to": t_to,
                                  "closed_interval": True},
                    "matched_versions": matched_versions,
                    "visible_hidden": visible_hidden,
                    "deferred_visible": deferred_visible,
                    "defer_lock_ids": [lk.lock_id for lk in defer_locks],
                    "deferred": bool(defer_locks),
                    "head_seq": self._head_seq_locked()}

    # ------------------------------------------------------ forensic locks
    def create_lock(self, body: dict) -> dict:
        """建立取证保留锁（锁号 + 可选指标 + =/!= 条件 + 有限毫秒闭区间）。

        重复锁号（仍在用）、非法区间、未知/已解除锁号等错误一律**不分配序号**。
        建锁自身不复活任何已被墓碑屏蔽的点；与在建墓碑重叠的在用墓碑回到
        “暂缓”态，待这些锁全部解除后按解除序号生效。
        """
        if not isinstance(body, dict):
            raise BadRequest("保留锁请求必须是对象")
        lock_id = normalize_lock_id(body)
        metric = metric_from_request(body)
        matchers = matchers_from_request(body)
        t_from, t_to = normalize_lock_range(body)
        spec = {"metric": metric,
                "matchers": [m.to_dict() for m in matchers],
                "from": t_from, "to": t_to}

        with self._mu:
            if lock_id in self._active_lock_ids:
                lk = self._active_lock_ids[lock_id]
                raise LockConflict(
                    f"保留锁已存在且仍在用: {lock_id}",
                    details={"lock_id": lock_id, "held_seq": lk.seq,
                             "seq_bumped": False})

            seq = self.next_seq
            tx_id = self.next_tx
            frames = [C.encode_frame(C.F_BEGIN, C.begin_payload(tx_id)),
                      C.encode_frame(C.F_LOCK, C.lock_payload(tx_id, lock_id, spec)),
                      C.encode_frame(C.F_COMMIT,
                                     C.commit_payload(tx_id, seq, C.KIND_LOCK))]
            self._append_wal(b"".join(frames))

            rec = LockRecord(seq=seq, tx_id=tx_id, lock_id=lock_id,
                             metric=metric, matchers=matchers,
                             t_from=t_from, t_to=t_to)
            self.locks.append(rec)
            self._index_lock_locked(rec)
            self.next_seq += 1
            self.next_tx += 1
            self._persist_state()
            return {"ok": True, "lock": rec.to_dict(),
                    "protected_visible": self._count_protected_visible_locked(
                        metric, matchers, t_from, t_to, None,
                        lock_uids=self._lock_uids_locked(rec)),
                    "head_seq": self._head_seq_locked()}
    def release_lock(self, lock_id: str, body: dict | None = None) -> dict:
        """解除取证保留锁。未知或已解除的锁号报错且不升序号。"""
        if not isinstance(lock_id, str) or not lock_id.strip():
            raise BadRequest("缺少锁号")
        lock_id = lock_id.strip()
        body = body if isinstance(body, dict) else {}
        snapshot_id = body.get("snapshot_id") or body.get("snapshot")

        with self._mu:
            target = self._active_lock_ids.get(lock_id)
            if target is None:
                known = any(lk.lock_id == lock_id for lk in self.locks)
                reason = "already_released" if known else "unknown"
                raise LockConflict(
                    ("保留锁已解除: " if known else "未知保留锁: ") + lock_id,
                    details={"lock_id": lock_id, "reason": reason,
                             "seq_bumped": False})

            # 先校验快照（若给出），避免“已生效但响应 404”的半提交观感
            boundary = None
            if snapshot_id:
                snap = self.snapshots.get(str(snapshot_id))
                if snap is None:
                    raise NotFound(f"快照不存在或已关闭: {snapshot_id}")
                boundary = snap.seq

            seq = self.next_seq
            tx_id = self.next_tx
            frames = [C.encode_frame(C.F_BEGIN, C.begin_payload(tx_id)),
                      C.encode_frame(C.F_UNLOCK, C.unlock_payload(tx_id, lock_id)),
                      C.encode_frame(C.F_COMMIT,
                                     C.commit_payload(tx_id, seq, C.KIND_UNLOCK))]
            self._append_wal(b"".join(frames))

            target.released = True
            target.release_seq = seq
            target.release_tx_id = tx_id
            self._unindex_lock_locked(target)
            self.next_seq += 1
            self.next_tx += 1
            self._persist_state()

            return {"ok": True, "lock": target.to_dict(),
                    "effective_seq": target.release_seq,
                    # 解锁后该锁区间内仍可读的受护/原始点数；与解锁前共用口径
                    # （快照视图下仍读受护原值）。
                    "protected_visible": self._count_protected_visible_locked(
                        target.metric, target.matchers, target.t_from, target.t_to,
                        boundary, lock_uids=self._lock_uids_locked(target)),
                    "snapshot_boundary_seq": boundary,
                    "head_seq": self._head_seq_locked()}

    def list_locks(self, query: dict | None = None) -> dict:
        """列出在用锁（默认）或全部历史锁；可传 snapshot_id 读快照视图。"""
        q = query or {}
        include_released = _truthy(q.get("include_released") or q.get("all"))
        lock_id = q.get("lock_id") or q.get("id")
        snap_id = q.get("snapshot_id") or q.get("snapshot")

        with self._mu:
            boundary = None
            if snap_id:
                snap = self.snapshots.get(str(snap_id))
                if snap is None:
                    raise NotFound(f"快照不存在或已关闭: {snap_id}")
                boundary = snap.seq

            def visible(lk: LockRecord) -> bool:
                # 快照视图：只看建锁序号 <= 快照边界；解除在其后则该视图仍视为在用
                if boundary is not None:
                    return lk.seq <= boundary
                return include_released or not lk.released
            out = []
            for lk in sorted(self.locks, key=lambda x: x.seq):
                if lock_id is not None and lk.lock_id != str(lock_id):
                    continue
                if not visible(lk):
                    continue
                d = lk.to_dict()
                if boundary is not None and not lk.released:
                    d["active"] = True
                elif boundary is not None and lk.release_seq is not None \
                        and lk.release_seq > boundary:
                    d["active"] = True
                if d["active"]:
                    d["protected_visible"] = self._count_protected_visible_locked(
                        lk.metric, lk.matchers, lk.t_from, lk.t_to, boundary,
                        lock_uids=self._lock_uids_locked(lk))
                out.append(d)
            return {"ok": True, "snapshot_boundary_seq": boundary,
                    "count": len(out), "locks": out,
                    "active_count": sum(1 for d in out if d["active"]),
                    "protected_visible": sum(d.get("protected_visible", 0)
                                             for d in out)}

    def _count_protected_visible_locked(self, metric, matchers, t_from, t_to,
                                        boundary, lock_uids=None) -> int:
        """统计锁区间内当前（或快照视图下）仍然可见的受护点数。

        即该视图下锁范围内仍可读到的证据点：既包括尚待墓碑清理的原始点，
        也包括被重叠墓碑暂缓保护的点；已被生效墓碑屏蔽的点不计入。
        给定 ``lock_uids``（锁命中的序列）时只扫描这些序列，避免随全库规模
        或已解除锁历史线性增长。
        """
        if lock_uids is not None:
            candidates_uids = list(dict.fromkeys(
                uid for uid in lock_uids if uid in self.series))
        else:
            candidates_uids = list(self.series)
        count = 0
        for uid in candidates_uids:
            sr = self.series.get(uid)
            if sr is None:
                continue
            if metric is not None and sr.metric != metric:
                continue
            if not all(m.matches(sr.labels) for m in matchers):
                continue
            for ts in self.points.get(uid, {}):
                if not ts_in_closed_range(ts, t_from, t_to):
                    continue
                if self._visible_point_locked(uid, ts, boundary) is None:
                    continue
                count += 1
        return count

    def _apply_sample(self, metric: str, labels: dict, ts: int, value: float,
                      seq: int, tx_id: int) -> None:
        metric = normalize_metric(metric)
        labels = normalize_labels(labels)
        uid = self._register_series_locked(metric, labels)
        self.points.setdefault(uid, {}).setdefault(ts, []).append(
            PointVersion(uid=uid, ts=ts, value=float(value), seq=seq, tx_id=tx_id))

    def _apply_tomb_spec(self, rec: dict, seq: int, tx_id: int) -> None:
        matchers = [Matcher(m["key"], m.get("op", "="), str(m["value"]))
                    for m in rec.get("matchers", [])]
        tomb = TombRecord(
            seq=seq, tx_id=tx_id, metric=rec.get("metric"),
            matchers=matchers, t_from=rec.get("from"), t_to=rec.get("to"))
        # 重放按 seq 升序：此刻 self.locks 恰为“建墓碑时已存在”的锁。
        # 其中在建墓碑时仍在用（尚未解除或解除序号晚于本墓碑）的重叠锁暂缓它。
        tomb.defer_locks = self._deferring_locks_for(tomb)
        self.tombs.append(tomb)
        self._index_tomb_locked(tomb)

    def _deferring_locks_for(self, tomb: TombRecord) -> list["LockRecord"]:
        out = []
        for lk in self.locks:
            if lk.seq >= tomb.seq:
                continue
            if lk.release_seq is not None and lk.release_seq < tomb.seq:
                continue  # 建墓碑前已解除：不影响
            if self._tomb_overlaps_lock(tomb.spec(), lk):
                out.append(lk)
        return out

    def _apply_lock_spec(self, rec: dict, seq: int, tx_id: int) -> None:
        matchers = [Matcher(m["key"], m.get("op", "="), str(m["value"]))
                    for m in rec.get("matchers", [])]
        lock = LockRecord(
            seq=seq, tx_id=tx_id, lock_id=rec["lock_id"],
            metric=rec.get("metric"), matchers=matchers,
            t_from=rec.get("from"), t_to=rec.get("to"))
        self.locks.append(lock)
        self._index_lock_locked(lock)
        # 注意：建锁**不**把既有墓碑拉回暂缓态——已被墓碑删除的点绝不复活。
        # 只有之后新建、与本锁重叠的墓碑才会被暂缓（见 write_tombstone）。
        # 空实现：建锁不改变既有墓碑的暂缓关系（见 _apply_lock_spec 注释）。
        return

    def _apply_unlock_spec(self, lock_id: str, seq: int, tx_id: int) -> None:
        for lk in reversed(self.locks):
            if lk.lock_id == lock_id and not lk.released:
                lk.released = True
                lk.release_seq = seq
                lk.release_tx_id = tx_id
                self._unindex_lock_locked(lk)
                return

    # ---------------------------------------------------------------- query
    def query(self, body: dict) -> dict:
        metric = metric_from_request(body)
        matchers = matchers_from_request(body)
        t_from, t_to = normalize_range(body)
        snap_id = body.get("snapshot_id") or body.get("snapshot")
        order = str(body.get("order", "asc")).lower()
        if order not in ("asc", "desc"):
            raise BadRequest("order 仅支持 asc / desc")
        limit = body.get("limit")
        if limit is not None:
            try:
                limit = int(limit)
                if limit <= 0:
                    raise ValueError
            except (TypeError, ValueError):
                raise BadRequest("limit 必须是正整数")

        with self._mu:
            boundary = None
            snap_info = None
            if snap_id:
                snap = self.snapshots.get(str(snap_id))
                if snap is None:
                    raise NotFound(f"快照不存在或已关闭: {snap_id}")
                boundary = snap.seq
                snap_info = snap.to_dict()
            head_seq = self._head_seq_locked()

            samples: list[dict] = []
            series_out: list[dict] = []
            for uid, sr in self.series.items():
                if metric is not None and sr.metric != metric:
                    continue
                if not all(m.matches(sr.labels) for m in matchers):
                    continue
                count = 0
                first_ts = None
                last_ts = None
                for ts in sorted(self.points.get(uid, {}).keys()):
                    if not ts_in_closed_range(ts, t_from, t_to):
                        continue
                    p = self._visible_point_locked(uid, ts, boundary)
                    if p is None:
                        continue
                    count += 1
                    first_ts = ts if first_ts is None else min(first_ts, ts)
                    last_ts = ts if last_ts is None else max(last_ts, ts)
                    samples.append({
                        "metric": sr.metric,
                        "labels": dict(sr.labels),
                        "series_id": uid_hex(uid),
                        "ts": ts,
                        "value": p.value,
                        "seq": p.seq,
                    })
                if count > 0:
                    series_out.append({
                        "series_id": uid_hex(uid),
                        "metric": sr.metric,
                        "labels": dict(sr.labels),
                        "visible_samples": count,
                        "first_ts": first_ts,
                        "last_ts": last_ts,
                    })

            def sort_key(s):
                return (s["ts"], s["metric"],
                        canonical_labels_json(s["labels"]))

            samples.sort(key=sort_key, reverse=(order == "desc"))
            if limit is not None:
                samples = samples[:limit]
            series_out.sort(key=lambda s: (s["metric"],
                                           canonical_labels_json(s["labels"])))
            return {
                "ok": True,
                "head_seq": head_seq,
                "snapshot": snap_info,
                "boundary_seq": boundary if boundary is not None else head_seq,
                "range": {"from": t_from, "to": t_to, "closed": True},
                "count": len(samples),
                "samples": samples,
                "series": series_out,
                "alive_series": len(series_out),
            }

    def list_series(self, body: dict | None = None) -> dict:
        body = body or {}
        body.setdefault("order", "asc")
        body["_samples_only"] = False
        return self.query(body)

    # ------------------------------------------------------------ snapshots
    def create_snapshot(self, name: str | None = None) -> dict:
        snap_id = "snap-" + uuid.uuid4().hex[:12]
        with self._mu:
            seq = self._head_seq_locked()
            rotated = self._rotate_wal_locked()
            files = sorted(p.name for p in self.layout.segments_dir.glob("*.dat")
                           if p.is_file())
            snap_dir = self.layout.snapshots_dir / snap_id
            pin_dir = snap_dir / "pin"
            pin_dir.mkdir(parents=True, exist_ok=True)
            pinned: list[str] = []
            for fname in files:
                src = self.layout.segments_dir / fname
                dst = pin_dir / fname
                if not dst.exists():
                    try:
                        os.link(src, dst)  # 同盘硬链接：建快照只占目录项/inode 引用
                    except OSError:
                        # 跨设备等极端情况下退化为复制（本布局同 root，不会发生）
                        shutil.copy2(src, dst)
                pinned.append(fname)
            created_ms = int(time.time() * 1000)
            manifest = {"id": snap_id, "name": name, "seq": seq,
                        "created_ms": created_ms, "files": pinned,
                        "rotated_wal_segment": rotated}
            atomic_write_json(snap_dir / "snapshot.json", manifest)
            snap = Snapshot(id=snap_id, seq=seq, created_ms=created_ms,
                             dir=snap_dir, pin_dir=pin_dir, files=pinned, name=name)
            self.snapshots[snap_id] = snap
            return snap.to_dict()

    def list_snapshots(self) -> list[dict]:
        with self._mu:
            return [s.to_dict() for s in sorted(
                self.snapshots.values(), key=lambda s: s.created_ms)]

    def get_snapshot(self, snap_id: str) -> dict:
        with self._mu:
            snap = self.snapshots.get(snap_id)
            if snap is None:
                raise NotFound(f"快照不存在或已关闭: {snap_id}")
            return snap.to_dict()

    def close_snapshot(self, snap_id: str) -> dict:
        with self._mu:
            snap = self.snapshots.pop(snap_id, None)
            if snap is None:
                raise NotFound(f"快照不存在或已关闭: {snap_id}")
            shutil.rmtree(snap.dir, ignore_errors=True)
            return {"ok": True, "closed": snap_id, "seq": snap.seq}

    def _rotate_wal_locked(self) -> str | None:
        """把活动 WAL 原子改名为不可变段（移动而非复制），并新建空 WAL。"""
        wal = self.layout.wal_path
        if not wal.exists() or wal.stat().st_size == 0:
            return None
        gen = self._next_file_gen()
        name = f"seg-{gen:06d}-{uuid.uuid4().hex[:8]}.dat"
        dst = self.layout.segments_dir / name
        self.layout.segments_dir.mkdir(parents=True, exist_ok=True)
        os.replace(wal, dst)
        self._fsync_dir(self.layout.wal_dir)
        self._fsync_dir(self.layout.segments_dir)
        with open(wal, "wb"):
            pass
        self._persist_state()
        return name

    @staticmethod
    def _fsync_dir(d: Path) -> None:
        try:
            fd = os.open(str(d), os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    # ----------------------------------------------------------- compaction
    def compact(self, *, prune: bool = True) -> dict:
        """刷盘压实：生成新检查点（临时段→原子改名），按闸门物理清旧点，
        并删除无快照 pin 的退位段。文件 IO 不持有状态锁，不挡并发读写。"""
        with self._compact_lock:
            with self._mu:
                base_seq = self._head_seq_locked()
                oldest_snap_seq = min((s.seq for s in self.snapshots.values()),
                                      default=None)
                pinned_registry = {f for s in self.snapshots.values()
                                   for f in s.files}
                series_out, points_out, tombs_out, stats = \
                    self._build_checkpoint_state_locked(prune, oldest_snap_seq)
                locks_out = [lk for lk in self.locks]
                gen = self._next_file_gen()
                cp_name = f"cp-{gen:06d}-{uuid.uuid4().hex[:8]}.dat"
                tmp_name = f"compact-{uuid.uuid4().hex[:12]}.dat.tmp"
                tmp_path = self.layout.tmp_segments_dir / tmp_name
                final_path = self.layout.segments_dir / cp_name
                created_ms = int(time.time() * 1000)

            # 锁外做文件 IO：并发写/读继续进行
            self._write_checkpoint(tmp_path, final_path, base_seq, created_ms,
                                   series_out, points_out, tombs_out, locks_out)

            with self._mu:
                head_now = self._head_seq_locked()
                pinned_disk = self._disk_pinned_names_locked()
                pinned = pinned_registry | pinned_disk
                deleted: list[str] = []
                kept_pinned: list[str] = []
                for p in sorted(self.layout.segments_dir.glob("*.dat")):
                    if p.name == cp_name:
                        continue
                    if p.name in pinned:
                        kept_pinned.append(p.name)
                        continue
                    try:
                        p.unlink()
                        deleted.append(p.name)
                    except FileNotFoundError:
                        pass
                wal_truncated = False
                if head_now == base_seq:
                    wal = self.layout.wal_path
                    if wal.exists() and wal.stat().st_size > 0:
                        with open(wal, "r+b") as f:
                            f.truncate(0)
                            f.flush()
                            os.fsync(f.fileno())
                        wal_truncated = True
                self._persist_state()
                self._fsync_dir(self.layout.segments_dir)

            return {
                "ok": True,
                "checkpoint": cp_name,
                "seq": base_seq,
                "prune_enabled": prune,
                "oldest_snapshot_seq": oldest_snap_seq,
                "pruned_versions": stats["pruned_versions"],
                "removed_empty_series": stats["removed_series"],
                "checkpoint_series": len(series_out),
                "checkpoint_points": len(points_out),
                "checkpoint_tombstones": len(tombs_out),
                "deleted_segments": deleted,
                "kept_pinned_segments": kept_pinned,
                "wal_truncated": wal_truncated,
                "concurrent_commit_during_compaction": head_now > base_seq,
            }

    def _build_checkpoint_state_locked(self, prune: bool, oldest_snap_seq: int | None):
        """按压实闸门决定哪些旧版本可物理丢弃。

        墓碑只有在**已经生效**（重叠保留锁全解）且 生效序号 <= 最早在用快照
        边界时才可物理清理；暂缓中的墓碑绝不清理其目标点。其它与锁无关的
        可安全墓碑仍按原规则清理（保留锁不拦无关清理）。
        """
        safe_tombs = []
        for t in self.tombs:
            if not prune:
                continue
            eff = t.effective_seq()
            if eff is None:
                continue  # 暂缓墓碑：屏蔽尚未生效，不物理清理
            if oldest_snap_seq is None or eff <= oldest_snap_seq:
                safe_tombs.append((t, eff))

        retained_points: list[PointVersion] = []
        pruned = 0
        for uid, sr in self.series.items():
            for ts, vers in self.points.get(uid, {}).items():
                for p in vers:
                    drop = False
                    for t, eff in safe_tombs:
                        if p.seq < eff and t.hits(sr.metric, sr.labels, ts):
                            drop = True
                            break
                    if drop:
                        pruned += 1
                    else:
                        retained_points.append(p)
        live_uids = {p.uid for p in retained_points}
        series_out = [sr for uid, sr in self.series.items() if uid in live_uids]
        removed_series = len(self.series) - len(series_out)
        return series_out, retained_points, list(self.tombs), {
            "pruned_versions": pruned, "removed_series": removed_series}

    def _write_checkpoint(self, tmp_path: Path, final_path: Path, seq: int,
                          created_ms: int, series_out, points_out, tombs_out,
                          locks_out=()) -> None:
        frames = [C.encode_frame(C.F_CP_BEGIN, C.cp_begin_payload(seq, created_ms))]
        for sr in series_out:
            frames.append(C.encode_frame(
                C.F_CP_SERIES,
                C.cp_series_payload(sr.uid, sr.metric,
                                     canonical_labels_json(sr.labels))))
        for p in points_out:
            frames.append(C.encode_frame(
                C.F_CP_POINT, C.cp_point_payload(p.uid, p.ts, p.value, p.seq)))
        for t in tombs_out:
            frames.append(C.encode_frame(C.F_CP_TOMB, C.cp_tomb_payload(t.seq, t.spec())))
        for lk in locks_out:
            frames.append(C.encode_frame(
                C.F_CP_LOCK, C.cp_lock_payload(lk.seq, lk.lock_id, {
                    **lk.spec(),
                    "released": lk.released,
                    "release_seq": lk.release_seq,
                })))
        record_count = (len(series_out) + len(points_out) + len(tombs_out)
                        + len(locks_out))
        frames.append(C.encode_frame(C.F_CP_END, C.cp_end_payload(seq, record_count)))
        tmp_path.parent.mkdir(parents=True, exist_ok=True)
        data = b"".join(frames)
        with open(tmp_path, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, final_path)
        self._fsync_dir(final_path.parent)

    def _disk_pinned_names_locked(self) -> set[str]:
        names: set[str] = set()
        if self.layout.snapshots_dir.exists():
            for pin in self.layout.snapshots_dir.glob("*/pin/*"):
                if pin.is_file():
                    names.add(pin.name)
        return names

    def flush(self) -> dict:
        """显式刷盘：把活动 WAL 轮转成不可变段（不做裁剪）。"""
        with self._mu:
            name = self._rotate_wal_locked()
            return {"ok": True, "rotated_segment": name,
                    "head_seq": self._head_seq_locked()}

    # ---------------------------------------------------------------- stats
    def stats(self) -> dict:
        with self._mu:
            def dir_size(p: Path) -> int:
                total = 0
                if not p.exists():
                    return 0
                for f in p.rglob("*"):
                    if f.is_file():
                        try:
                            total += f.stat().st_size
                        except OSError:
                            pass
                return total

            seg_files = sorted(p.name for p in self.layout.segments_dir.glob("*.dat")
                               if p.is_file()) if self.layout.segments_dir.exists() else []
            return {
                "ok": True,
                "root": str(self.layout.root),
                "head_seq": self._head_seq_locked(),
                "next_seq": self.next_seq,
                "series_count": len(self.series),
                "point_versions": sum(len(v) for byts in self.points.values()
                                      for v in byts.values()),
                "tomestones": len(self.tombs),
                "lock_count": len(self.locks),
                "active_lock_count": len(self._active_locks),
                "snapshot_count": len(self.snapshots),
                "snapshots": self.list_snapshots(),
                "segment_files": seg_files,
                "wal_bytes": self.layout.wal_path.stat().st_size
                if self.layout.wal_path.exists() else 0,
                "segments_bytes": dir_size(self.layout.segments_dir),
                "snapshots_bytes": dir_size(self.layout.snapshots_dir),
                "recovery_report": self.recovery_report,
            }
