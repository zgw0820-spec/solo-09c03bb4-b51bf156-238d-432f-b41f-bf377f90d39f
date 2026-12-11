"""内置、可重复的异常盘面生成器。

生成的 ``--out`` 目录是一份“掉电后”的本地盘面，包含题目要求的四类异常:

* 交错未提交: tx=10/11/21 的记录在 WAL 中交错出现，其中 10/21 没有 COMMIT；
* 乱序提交: WAL 内 COMMIT 的 seq 文件顺序为 1,2,4,3（tx=12 的 seq=3 晚于 tx=11 的 seq=4）；
* WAL 尾截断: 末尾一个 SAMPLE 帧只写了一半（外加垃圾字节），恢复应报截断偏移；
* 压实残件: ``segments/tmp/*.dat.tmp`` 与 ``segments/*.tmp``、``meta/*.tmp``。

同时放入一个合法的已封段 ``segments/seg-000001-fixture.dat``（含 seq=6/7 的
已提交样本与墓碑），用于证明恢复会合并保留段数据。

固定内容 + 固定偏移，因此任何机器上重复生成的盘面语义与字节布局一致。
"""
from __future__ import annotations

import json
import os
from pathlib import Path

from . import codec as C
from .model import canonical_labels_json, normalize_labels, normalize_metric, series_uid

SEED = 20261210


def _sample_frame(tx: int, metric: str, labels: dict, ts: int, value: float) -> bytes:
    m = normalize_metric(metric)
    lab = normalize_labels(labels)
    uid = series_uid(m, lab)
    return C.encode_frame(
        C.F_SAMPLE,
        C.sample_payload(tx, uid, ts, float(value), m, canonical_labels_json(lab)),
    )


def _tomb_frame(tx: int, spec: dict) -> bytes:
    return C.encode_frame(C.F_TOMBSTONE, C.tombstone_payload(tx, spec))


def _begin(tx: int) -> bytes:
    return C.encode_frame(C.F_BEGIN, C.begin_payload(tx))


def _commit(tx: int, seq: int, kind: int = C.KIND_WRITE) -> bytes:
    return C.encode_frame(C.F_COMMIT, C.commit_payload(tx, seq, kind))


def build_fixture(out: str | os.PathLike, *, seed: int = SEED, force: bool = False) -> dict:
    out = Path(out)
    if out.exists() and any(out.iterdir()) and not force:
        raise FileExistsError(f"fixture 目录非空（加 --force 覆盖）: {out}")
    layout_dirs = {
        "wal": out / "wal",
        "segments": out / "segments",
        "tmpseg": out / "segments" / "tmp",
        "meta": out / "meta",
        "snapshots": out / "snapshots",
    }
    for d in layout_dirs.values():
        d.mkdir(parents=True, exist_ok=True)

    wal = bytearray()
    offsets: dict[str, int] = {}

    def emit(b: bytes, tag: str | None = None) -> int:
        off = len(wal)
        wal.extend(b)
        if tag:
            offsets[tag] = off
        return off

    # ---- tx=1 seq=1: 三条已提交样本 -------------------------------------
    emit(_begin(1))
    emit(_sample_frame(1, "cpu.usage", {"host": "h1", "env": "prod"}, 1000, 10.0))
    emit(_sample_frame(1, "cpu.usage", {"host": "h1", "env": "prod"}, 2000, 20.0))
    emit(_sample_frame(1, "cpu.usage", {"host": "h2", "env": "prod"}, 1000, 1.0))
    emit(_commit(1, 1), "commit_tx1")

    # ---- tx=2 seq=2 ------------------------------------------------------
    emit(_begin(2))
    emit(_sample_frame(2, "mem.used", {"host": "h1", "env": "dev"}, 1000, 5.0))
    emit(_sample_frame(2, "cpu.usage", {"host": "h1", "env": "prod"}, 3000, 30.0))
    emit(_commit(2, 2), "commit_tx2")

    # ---- 交错未提交区: tx=10 与 tx=11 的记录穿插 -------------------------
    emit(_begin(10), "begin_tx10")
    emit(_sample_frame(10, "cpu.usage", {"host": "h1", "env": "prod"}, 4000, 999.0),
         "sample_tx10_a")
    emit(_begin(11), "begin_tx11")
    emit(_sample_frame(11, "cpu.usage", {"host": "h2", "env": "prod"}, 2000, 2.0),
         "sample_tx11")
    emit(_sample_frame(10, "mem.used", {"host": "h1", "env": "dev"}, 5000, 888.0),
         "sample_tx10_b")
    # tx=11 先提交，占用 seq=4（文件顺序上早于 seq=3 的墓碑）
    emit(_commit(11, 4), "commit_tx11_seq4")

    # ---- tx=12 seq=3: h1 的 cpu 闭区间 [1000,2000] 墓碑（乱序提交） ------
    tomb_h1_cpu = {
        "metric": "cpu.usage",
        "matchers": [{"key": "host", "op": "=", "value": "h1"}],
        "from": 1000, "to": 2000,
    }
    emit(_begin(12), "begin_tx12")
    emit(_tomb_frame(12, tomb_h1_cpu), "tomb_tx12")
    emit(_commit(12, 3, C.KIND_TOMBSTONE), "commit_tx12_seq3")

    # ---- tx=13 seq=5: 墓碑后同毫秒补写 h1@1000=11（应可见、不冲突） -----
    emit(_begin(13), "begin_tx13")
    emit(_sample_frame(13, "cpu.usage", {"host": "h1", "env": "prod"}, 1000, 11.0),
         "sample_tx13_rewrite")
    emit(_commit(13, 5), "commit_tx13_seq5")

    # ---- tx=21: 完整但永远不会提交的事务（与尾部分开） --------------------
    emit(_begin(21), "begin_tx21")
    emit(_sample_frame(21, "cpu.usage", {"host": "h2", "env": "prod"}, 9999, 777.0),
         "sample_tx21")

    # ---- WAL 尾截断: tx=20 的 SAMPLE 只写了一半 + 少量垃圾字节 -----------
    emit(_begin(20), "begin_tx20")
    torn_full = _sample_frame(20, "disk.io", {"host": "h1", "dev": "sda"},
                               777, 42.0)
    torn_offset = len(wal)
    partial = torn_full[: max(12, len(torn_full) // 2)]
    wal += partial
    wal += b"\xde\xad\xbe\xef\x00"  # 掉电时的尾部杂散字节

    wal_path = layout_dirs["wal"] / "wal.log"
    with open(wal_path, "wb") as f:
        f.write(bytes(wal))
        f.flush()
        os.fsync(f.fileno())

    # ---- 合法已封段: seq=6 写样本, seq=7 写 dev/mem 墓碑 -----------------
    seg = bytearray()
    seg += _begin(30)
    seg += _sample_frame(30, "net.rx", {"host": "h1", "iface": "eth0"}, 500, 123.45)
    seg += _sample_frame(30, "cpu.usage", {"host": "h2", "env": "prod"}, 4000, 40.0)
    seg += _commit(30, 6)
    seg += _begin(31)
    seg_tomb_dev_mem = {
        "metric": "mem.used",
        "matchers": [{"key": "env", "op": "=", "value": "dev"}],
        "from": 1000, "to": 1000,
    }
    seg += _tomb_frame(31, seg_tomb_dev_mem)
    seg += _commit(31, 7, C.KIND_TOMBSTONE)
    seg_path = layout_dirs["segments"] / "seg-000001-fixture.dat"
    with open(seg_path, "wb") as f:
        f.write(bytes(seg))
        f.flush()
        os.fsync(f.fileno())

    # ---- 压实残件（恢复应清除） ------------------------------------------
    residual1 = layout_dirs["tmpseg"] / "compact-deadbeef.dat.tmp"
    residual1.write_bytes(b"TS1F\x00\x00\x00\x05\x10junk-not-a-real-frame")
    residual2 = layout_dirs["segments"] / "compact-residual-000002.tmp"
    residual2.write_bytes(bytes(range(256)) * 4)
    residual3 = layout_dirs["meta"] / "state.json.tmp"
    residual3.write_text('{"next_seq": 50, "next_tx_id": 999, "half":', encoding="utf-8")

    # ---- 一份与日志不符的陈旧 state（恢复应以日志为准对账） --------------
    (layout_dirs["meta"] / "state.json").write_text(
        json.dumps({"schema_version": 1, "next_seq": 50, "next_tx_id": 999,
                    "compact_gen": 0}),
        encoding="utf-8",
    )

    manifest = {
        "seed": seed,
        "wal": {
            "path": "wal/wal.log",
            "size": len(wal),
            "torn_frame_offset": torn_offset,
            "offsets": offsets,
        },
        "segment": "segments/seg-000001-fixture.dat",
        "residuals": [
            "segments/tmp/compact-deadbeef.dat.tmp",
            "segments/compact-residual-000002.tmp",
            "meta/state.json.tmp",
        ],
        "expected": {
            "committed_tx_ids": [1, 2, 11, 12, 13, 30, 31],
            "discarded_tx_ids": [10, 20, 21],
            "out_of_order": [{"tx_id": 12, "seq": 3, "after_seq": 4}],
            "max_seq": 7,
            "next_seq_after_recovery": 8,
            "visible_samples": [
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 1000, "value": 11.0},
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 3000, "value": 30.0},
                {"metric": "cpu.usage", "labels": {"host": "h2", "env": "prod"},
                 "ts": 1000, "value": 1.0},
                {"metric": "cpu.usage", "labels": {"host": "h2", "env": "prod"},
                 "ts": 2000, "value": 2.0},
                {"metric": "cpu.usage", "labels": {"host": "h2", "env": "prod"},
                 "ts": 4000, "value": 40.0},
                {"metric": "net.rx", "labels": {"host": "h1", "iface": "eth0"},
                 "ts": 500, "value": 123.45},
            ],
            "hidden_after_recovery": [
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 1000, "value": 10.0, "reason": "tombstone seq=3 masks seq=1"},
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 2000, "value": 20.0, "reason": "closed interval includes 2000"},
                {"metric": "mem.used", "labels": {"host": "h1", "env": "dev"},
                 "ts": 1000, "value": 5.0, "reason": "tombstone seq=7 masks seq=2"},
            ],
            "discarded_sample_values": [999.0, 888.0, 777.0, 42.0],
        },
    }
    (out / "FIXTURE.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest


# --------------------------------------------------------------------------
# 取证保留锁异常盘面：未提交建解锁、锁/墓碑乱序提交、WAL 尾半写、临时残件
# --------------------------------------------------------------------------

def _lock_frame(tx: int, lock_id: str, spec: dict) -> bytes:
    return C.encode_frame(C.F_LOCK, C.lock_payload(tx, lock_id, spec))


def _unlock_frame(tx: int, lock_id: str) -> bytes:
    return C.encode_frame(C.F_UNLOCK, C.unlock_payload(tx, lock_id))


def build_lock_fixture(out: str | os.PathLike, *, seed: int = SEED,
                       force: bool = False) -> dict:
    """生成包含取证保留锁异常的固定盘面。

    * 锁与墓碑**乱序提交**：COMMIT 的文件顺序为 ``1,3,2,4``（锁 seq=2 的
      提交帧排在墓碑 seq=3 之后），恢复须按 seq 重排后重建“墓碑被锁暂缓”；
    * 未提交的建锁 ``L-ghost``、未提交的解锁 ``L-open``、未提交的脏样本
      一律作废（不得改变锁态）；
    * WAL 尾半写 SAMPLE 帧 + 杂散字节，恢复报截断偏移并截断；
    * 压实临时残件与半写 state；
    * 合法已封段含仍在用的 ``L-seg`` 与受其保护的暂缓墓碑；
    * 固定快照清单 ``snap-fixture``（边界 seq=3，即解锁前）用于校验快照读数。
    """
    out = Path(out)
    if out.exists() and any(out.iterdir()) and not force:
        raise FileExistsError(f"fixture 目录非空（加 --force 覆盖）: {out}")
    for d in ("wal", "segments/tmp", "meta", "snapshots"):
        (out / d).mkdir(parents=True, exist_ok=True)

    wal = bytearray()
    offsets: dict[str, int] = {}

    def emit(b: bytes, tag: str | None = None) -> int:
        off = len(wal)
        wal.extend(b)
        if tag:
            offsets[tag] = off
        return off

    h1 = {"host": "h1", "env": "prod"}
    h2 = {"host": "h2", "env": "prod"}
    h3 = {"host": "h3", "env": "prod"}

    # ---- tx=1 seq=1：三条样本 -------------------------------------------
    emit(_begin(1), "begin_tx1")
    emit(_sample_frame(1, "cpu.usage", h1, 1000, 10.0), "sample_tx1_a")
    emit(_sample_frame(1, "cpu.usage", h1, 2000, 20.0), "sample_tx1_b")
    emit(_sample_frame(1, "cpu.usage", h2, 1000, 5.0), "sample_tx1_c")
    emit(_commit(1, 1), "commit_tx1_seq1")

    # ---- 交错：tx=3（墓碑 seq=3）先提交，tx=2（锁 seq=2）后提交 ---------
    emit(_begin(2), "begin_tx2_lock")
    emit(_lock_frame(2, "L-case", {
        "metric": "cpu.usage",
        "matchers": [{"key": "host", "op": "=", "value": "h1"}],
        "from": 1000, "to": 2000,
    }), "lock_tx2_Lcase")

    emit(_begin(3), "begin_tx3_tomb")
    emit(_tomb_frame(3, {
        "metric": "cpu.usage",
        "matchers": [{"key": "host", "op": "=", "value": "h1"}],
        "from": 1000, "to": 2000,
    }), "tomb_tx3")
    emit(_commit(3, 3, C.KIND_TOMBSTONE), "commit_tx3_seq3")   # 文件序第 2 个提交
    emit(_commit(2, 2, C.KIND_LOCK), "commit_tx2_seq2")        # 乱序：晚于 seq=3

    # ---- tx=4 seq=4：解锁 -> 暂缓墓碑生效（守卫=max(3,4)=4） ------------
    emit(_begin(4), "begin_tx4_unlock")
    emit(_unlock_frame(4, "L-case"), "unlock_tx4_Lcase")
    emit(_commit(4, 4, C.KIND_UNLOCK), "commit_tx4_seq4")

    # ---- tx=5 seq=5：解锁后同毫秒补写新值，应可见 -----------------------
    emit(_begin(5), "begin_tx5_backfill")
    emit(_sample_frame(5, "cpu.usage", h1, 1000, 11.0), "sample_tx5_backfill")
    emit(_commit(5, 5), "commit_tx5_seq5")

    # ---- tx=6 seq=6 / tx=7 seq=7 / tx=8 seq=8：在用锁保护的 h3 ---------
    emit(_begin(6), "begin_tx6")
    emit(_sample_frame(6, "cpu.usage", h3, 500, 50.0), "sample_tx6_h3")
    emit(_commit(6, 6), "commit_tx6_seq6")
    emit(_begin(7), "begin_tx7_lock")
    emit(_lock_frame(7, "L-open", {
        "metric": "cpu.usage",
        "matchers": [{"key": "host", "op": "=", "value": "h3"}],
        "from": 0, "to": 1000,
    }), "lock_tx7_Lopen")
    emit(_commit(7, 7, C.KIND_LOCK), "commit_tx7_seq7")
    emit(_begin(8), "begin_tx8_tomb")
    emit(_tomb_frame(8, {
        "metric": "cpu.usage",
        "matchers": [{"key": "host", "op": "=", "value": "h3"}],
        "from": 0, "to": 1000,
    }), "tomb_tx8")
    emit(_commit(8, 8, C.KIND_TOMBSTONE), "commit_tx8_seq8")   # 被 L-open 暂缓

    # ---- 未提交：建锁 L-ghost / 解锁 L-open / 脏样本 777 ----------------
    emit(_begin(10), "begin_tx10")
    emit(_lock_frame(10, "L-ghost", {
        "metric": "cpu.usage", "matchers": [], "from": 0, "to": 9999,
    }), "lock_tx10_uncommitted")
    emit(_begin(11), "begin_tx11")
    emit(_unlock_frame(11, "L-open"), "unlock_tx11_uncommitted")
    emit(_begin(12), "begin_tx12")
    emit(_sample_frame(12, "cpu.usage", h1, 9000, 777.0), "sample_tx12_uncommitted")

    # ---- WAL 尾半写 + 杂散字节 ------------------------------------------
    emit(_begin(20), "begin_tx20")
    torn_full = _sample_frame(20, "disk.io", {"host": "h1", "dev": "sda"},
                              777, 42.0)
    torn_offset = len(wal)
    wal += torn_full[: max(12, len(torn_full) // 2)]
    wal += b"\xde\xad\xbe\xef\x00"

    (out / "wal" / "wal.log").write_bytes(bytes(wal))

    # ---- 合法已封段：仍在用的 L-seg 暂缓其后的墓碑 ----------------------
    seg = bytearray()
    seg += _begin(30)
    seg += _sample_frame(30, "net.rx", {"host": "h1", "iface": "eth0"}, 500, 123.45)
    seg += _commit(30, 10)
    seg += _begin(31)
    seg += _lock_frame(31, "L-seg", {
        "metric": "net.rx", "matchers": [], "from": 0, "to": 1000,
    })
    seg += _commit(31, 11, C.KIND_LOCK)
    seg += _begin(32)
    seg += _tomb_frame(32, {
        "metric": "net.rx", "matchers": [], "from": 0, "to": 1000,
    })
    seg += _commit(32, 12, C.KIND_TOMBSTONE)   # 暂缓（L-seg 未解除）
    (out / "segments" / "seg-000001-lockfixture.dat").write_bytes(bytes(seg))

    # ---- 固定快照清单：边界 seq=3（解锁之前） ---------------------------
    snap_dir = out / "snapshots" / "snap-fixture"
    (snap_dir / "pin").mkdir(parents=True, exist_ok=True)
    (snap_dir / "snapshot.json").write_text(json.dumps({
        "id": "snap-fixture", "name": "pre-release", "seq": 3,
        "created_ms": 1700000000003, "files": [],
        "rotated_wal_segment": None,
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    # ---- 压实残件与半写 meta -------------------------------------------
    (out / "segments" / "tmp" / "compact-deadbeef.dat.tmp").write_bytes(
        b"TS1F\x00\x00\x00\x05\x10junk-not-a-real-frame")
    (out / "segments" / "compact-residual-000002.tmp").write_bytes(
        bytes(range(256)) * 4)
    (out / "meta" / "state.json.tmp").write_text(
        '{"next_seq": 50, "next_tx_id": 999, "half":', encoding="utf-8")
    (out / "meta" / "state.json").write_text(
        json.dumps({"schema_version": 1, "next_seq": 50, "next_tx_id": 999,
                    "compact_gen": 0}), encoding="utf-8")

    manifest = {
        "seed": seed,
        "kind": "lock-forensics",
        "wal": {
            "path": "wal/wal.log",
            "size": len(wal),
            "torn_frame_offset": torn_offset,
            "offsets": offsets,
        },
        "segment": "segments/seg-000001-lockfixture.dat",
        "residuals": [
            "segments/tmp/compact-deadbeef.dat.tmp",
            "segments/compact-residual-000002.tmp",
            "meta/state.json.tmp",
        ],
        "snapshot": {"id": "snap-fixture", "seq": 3},
        "expected": {
            "committed_tx_ids": [1, 2, 3, 4, 5, 6, 7, 8, 30, 31, 32],
            "discarded_tx_ids": [10, 11, 12, 20],
            "out_of_order": [{"tx_id": 2, "seq": 2, "after_seq": 3}],
            "max_seq": 12,
            "next_seq_after_recovery": 13,
            "locks_after_recovery": [
                {"lock_id": "L-case", "seq": 2, "active": False, "release_seq": 4},
                {"lock_id": "L-open", "seq": 7, "active": True, "release_seq": None},
                {"lock_id": "L-seg", "seq": 11, "active": True, "release_seq": None},
            ],
            "deferred_tombstones": [
                {"tx_id": 3, "seq": 3, "defer_lock_ids": ["L-case"],
                 "effective_seq": 4},
                {"tx_id": 8, "seq": 8, "defer_lock_ids": ["L-open"],
                 "effective_seq": None},
                {"tx_id": 32, "seq": 12, "defer_lock_ids": ["L-seg"],
                 "effective_seq": None},
            ],
            "head_visible_samples": [
                {"metric": "cpu.usage", "labels": h1, "ts": 1000, "value": 11.0},
                {"metric": "cpu.usage", "labels": h2, "ts": 1000, "value": 5.0},
                {"metric": "cpu.usage", "labels": h3, "ts": 500, "value": 50.0},
                {"metric": "net.rx", "labels": {"host": "h1", "iface": "eth0"},
                 "ts": 500, "value": 123.45},
            ],
            "snapshot_visible_samples": [
                {"metric": "cpu.usage", "labels": h1, "ts": 1000, "value": 10.0},
                {"metric": "cpu.usage", "labels": h1, "ts": 2000, "value": 20.0},
                {"metric": "cpu.usage", "labels": h2, "ts": 1000, "value": 5.0},
            ],
            "discarded_sample_values": [777.0, 42.0],
        },
    }
    (out / "FIXTURE.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest
