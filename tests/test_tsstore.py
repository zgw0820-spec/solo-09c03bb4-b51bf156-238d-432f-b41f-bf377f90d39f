"""TSStore 全量测试：语义、恢复、压实、并发与 HTTP API。

运行:
    python -m unittest discover -s tests -v
"""
from __future__ import annotations

import json
import shutil
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from tsstore.api import build_server
from tsstore.engine import Engine
from tsstore.fixture import build_fixture, build_lock_fixture
from tsstore.model import Matcher, normalize_labels, series_uid
from tsstore.recovery import repair_disk


def http_request(base: str, method: str, path: str, body=None):
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json; charset=utf-8"})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8")
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"raw": raw}


class NormalizationTests(unittest.TestCase):
    def test_empty_values_dropped_and_order_independent(self):
        a = normalize_labels({"b": "2", "a": "", "c": None, "d": " x "})
        b = normalize_labels({"d": "x", "c": None, "a": "   ", "b": "2"})
        self.assertEqual(a, {"b": "2", "d": "x"})
        self.assertEqual(a, b)
        self.assertEqual(series_uid("m", a), series_uid("m", b))
        self.assertNotEqual(series_uid("m", a), series_uid("other", a))

    def test_ne_matcher_missing_label_matches(self):
        m = Matcher("env", "!=", "prod")
        self.assertTrue(m.matches({"host": "h1"}))       # 缺失等价空
        self.assertTrue(m.matches({"env": "dev"}))
        self.assertFalse(m.matches({"env": "prod"}))
        eq = Matcher("env", "=", "prod")
        self.assertFalse(eq.matches({"host": "h1"}))


class EngineSemanticsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ts-test-")
        self.dir = Path(self.tmp) / "data"
        self.engine = Engine.open(self.dir)

    def tearDown(self):
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_batch_atomic_idempotent_and_conflict_no_seq_bump(self):
        r = self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1", "empty": ""}, "ts": 1000, "value": 1.0},
            {"metric": "cpu", "labels": {"host": "h2"}, "ts": 1000, "value": 2.0},
            {"metric": "mem", "labels": {"host": "h1"}, "ts": 500, "value": 9.5},
        ])
        self.assertEqual((r["accepted"], r["seq"]), (3, 1))
        self.assertEqual(self.engine.next_seq, 2)

        # 完全重复批：幂等 no-op，不分配新序号
        r2 = self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h2"}, "ts": 1000, "value": 2.0},
            {"metric": "mem", "labels": {"host": "h1"}, "ts": 500, "value": 9.5},
        ])
        self.assertTrue(r2["idempotent"])
        self.assertEqual(r2["accepted"], 0)
        self.assertIsNone(r2["seq"])
        self.assertEqual(self.engine.next_seq, 2)

        # 同序列同毫秒异值：整批拒收，序号不升，批内其它好样本也不落
        before_wal = (self.dir / "wal" / "wal.log").stat().st_size
        with self.assertRaises(Exception) as cm:
            self.engine.write_samples([
                {"metric": "cpu", "labels": {"host": "h1"}, "ts": 1000, "value": 1.5},
                {"metric": "disk", "labels": {"host": "h1"}, "ts": 1, "value": 7.0},
            ])
        self.assertEqual(cm.exception.status, 409)
        self.assertTrue(cm.exception.details["seq_bumped"] is False)
        self.assertEqual(self.engine.next_seq, 2)
        self.assertEqual((self.dir / "wal" / "wal.log").stat().st_size, before_wal)

        # 被拒批中的好样本不存在
        q = self.engine.query({"metric": "disk"})
        self.assertEqual(q["samples"], [])
        # 原值仍在
        q = self.engine.query({"metric": "cpu", "labels": {"host": "h1"}})
        self.assertEqual([s["value"] for s in q["samples"]], [1.0])

    def test_tombstone_seq_guard_and_post_tombstone_rewrite(self):
        self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 100, "value": 10.0},
        ])  # seq1
        t = self.engine.write_tombstone({
            "metric": "cpu",
            "matchers": [{"key": "host", "op": "=", "value": "h1"}],
            "from": 100, "to": 100,
        })  # seq2
        self.assertEqual(t["tombstone"]["seq"], 2)
        self.assertEqual(t["visible_hidden"], 1)

        self.assertEqual(self.engine.query({"metric": "cpu", "from": 100, "to": 100})["samples"], [])

        # 墓碑后同毫秒补写异值：允许，新值可见，且不与被删值冲突
        r = self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 100, "value": 11.0},
        ])  # seq3
        self.assertEqual(r["seq"], 3)
        q = self.engine.query({"metric": "cpu", "from": 100, "to": 100})
        self.assertEqual(len(q["samples"]), 1)
        self.assertEqual(q["samples"][0]["value"], 11.0)
        self.assertEqual(q["samples"][0]["seq"], 3)

        # 再写异值仍与当前可见值冲突且不升序号
        with self.assertRaises(Exception) as cm:
            self.engine.write_samples([
                {"metric": "cpu", "labels": {"host": "h1"}, "ts": 100, "value": 12.0}])
        self.assertEqual(cm.exception.status, 409)
        self.assertEqual(self.engine.next_seq, 4)  # seq1,2,3 已用，下一个是 4

        # 同值重放幂等
        r = self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 100, "value": 11.0}])
        self.assertTrue(r["idempotent"])
        self.assertEqual(self.engine.next_seq, 4)

    def test_matchers_ne_and_closed_interval(self):
        self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1", "env": "prod"}, "ts": 100, "value": 1},
            {"metric": "cpu", "labels": {"host": "h1", "env": "prod"}, "ts": 200, "value": 2},
            {"metric": "cpu", "labels": {"host": "h1", "env": "prod"}, "ts": 201, "value": 3},
            {"metric": "cpu", "labels": {"host": "h2", "env": "dev"}, "ts": 150, "value": 4},
        ])
        # 闭区间 [100,200] 命中 100 与 200，不命中 201
        t = self.engine.write_tombstone({
            "metric": "cpu",
            "matchers": [{"key": "env", "op": "!=", "value": "prod"}],
            "from": 100, "to": 200,
        })
        # env!=prod 命中 h2/dev 的 150；h1/prod 不命中
        self.assertEqual(t["visible_hidden"], 1)
        q = self.engine.query({"metric": "cpu", "from": 0, "to": 10000})
        vals = {(s["labels"]["host"], s["ts"]): s["value"] for s in q["samples"]}
        self.assertIn(("h1", 100), vals)
        self.assertIn(("h1", 200), vals)
        self.assertIn(("h1", 201), vals)
        self.assertNotIn(("h2", 150), vals)

        # = 条件 + 闭区间边界
        self.engine.write_tombstone({
            "metric": "cpu",
            "labels": {"host": "h1"},
            "from": 200, "to": 201,
        })
        q = self.engine.query({"metric": "cpu", "from": 0, "to": 10000})
        ts_h1 = sorted(s["ts"] for s in q["samples"] if s["labels"]["host"] == "h1")
        self.assertEqual(ts_h1, [100])  # 200、201 均被闭区间墓碑屏蔽

    def test_snapshot_isolation(self):
        self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 100, "value": 1.0}])
        snap = self.engine.create_snapshot("before-delete")
        sid = snap["id"]
        self.assertEqual(snap["seq"], 1)
        pin = self.engine.snapshots[sid].pin_dir
        seg_files = list(Path(self.dir, "segments").glob("seg-*.dat"))
        self.assertEqual(len(seg_files), 1)
        self.assertTrue((pin / seg_files[0].name).exists())  # 硬链接钉盘

        self.engine.write_tombstone({
            "metric": "cpu", "labels": {"host": "h1"}, "from": 100, "to": 100})

        head = self.engine.query({"metric": "cpu", "from": 100, "to": 100})
        self.assertEqual(head["samples"], [])
        old = self.engine.query({"metric": "cpu", "from": 100, "to": 100,
                                "snapshot_id": sid})
        self.assertEqual(old["samples"][0]["value"], 1.0)
        self.assertEqual(old["boundary_seq"], 1)

        # 不存在的快照 -> 404
        with self.assertRaises(Exception) as cm:
            self.engine.query({"snapshot_id": "snap-nope"})
        self.assertEqual(cm.exception.status, 404)

    def test_compaction_gate_and_segment_retirement(self):
        self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 100, "value": 1.0}])
        snap = self.engine.create_snapshot("open-old")
        sid = snap["id"]
        seg_name = snap["pinned_files"][0]
        self.assertTrue(seg_name.startswith("seg-"))

        self.engine.write_tombstone({
            "metric": "cpu", "labels": {"host": "h1"}, "from": 100, "to": 100})

        # 压实#1：最早快照 seq=1 早于墓碑 seq=2 => 闸门关闭，不物理清旧点，
        # 被 pin 的退位段保留
        c1 = self.engine.compact()
        self.assertEqual(c1["oldest_snapshot_seq"], 1)
        self.assertEqual(c1["pruned_versions"], 0)
        self.assertEqual(c1["removed_empty_series"], 0)
        self.assertIn(seg_name, c1["kept_pinned_segments"])
        cp1 = c1["checkpoint"]
        self.assertTrue((self.dir / "segments" / cp1).exists())
        self.assertTrue((self.dir / "segments" / seg_name).exists())

        # 旧快照仍读原值（运行期 MVCC）
        old = self.engine.query({"metric": "cpu", "snapshot_id": sid})
        self.assertEqual(old["samples"][0]["value"], 1.0)

        # 关快照
        self.engine.close_snapshot(sid)
        self.assertFalse(self.engine.snapshots)
        self.assertFalse((self.dir / "snapshots" / sid).exists())

        # 再压实：闸门打开，物理清旧点、剔除空序列、删退位段（含上一代检查点）
        c2 = self.engine.compact()
        self.assertIsNone(c2["oldest_snapshot_seq"])
        self.assertGreaterEqual(c2["pruned_versions"], 1)
        self.assertEqual(c2["removed_empty_series"], 1)
        self.assertIn(seg_name, c2["deleted_segments"])
        self.assertIn(cp1, c2["deleted_segments"])
        self.assertTrue((self.dir / "segments" / c2["checkpoint"]).exists())
        self.assertFalse((self.dir / "segments" / seg_name).exists())
        self.assertFalse((self.dir / "segments" / cp1).exists())

        # 头视图仍为空（墓碑保留）
        q = self.engine.query({"metric": "cpu"})
        self.assertEqual(q["samples"], [])
        stats = self.engine.stats()
        self.assertEqual(stats["tomestones"], 1)

    def test_snapshot_and_pruned_checkpoint_survive_restart(self):
        self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 100, "value": 1.0}])
        snap = self.engine.create_snapshot("persist-me")
        sid = snap["id"]
        self.engine.write_tombstone({
            "metric": "cpu", "labels": {"host": "h1"}, "from": 100, "to": 100})
        self.engine.compact()  # 快照在用 -> 全量检查点
        self.engine.close()

        e2 = Engine.open(self.dir)
        try:
            self.assertIn(sid, e2.snapshots)
            old = e2.query({"metric": "cpu", "snapshot_id": sid})
            self.assertEqual(old["samples"][0]["value"], 1.0)
            head = e2.query({"metric": "cpu"})
            self.assertEqual(head["samples"], [])
            # 恢复后可继续写，序号衔接
            r = e2.write_samples([
                {"metric": "cpu", "labels": {"host": "h2"}, "ts": 1, "value": 2.0}])
            self.assertEqual(r["seq"], 3)  # 原 seq 1 写 + seq 2 墓碑
        finally:
            e2.close()

    def test_concurrent_writes_queries_and_compaction(self):
        n_threads, per_thread = 8, 40
        errors = []
        accepted = {"n": 0}
        lock = threading.Lock()

        def writer(t):
            try:
                for i in range(per_thread):
                    r = self.engine.write_samples([{
                        "metric": "stress",
                        "labels": {"w": str(t)},
                        "ts": t * 100000 + i,
                        "value": float(t * 1000 + i),
                    }])
                    with lock:
                        accepted["n"] += r["accepted"]
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        def reader():
            try:
                for _ in range(200):
                    self.engine.query({"metric": "stress"})
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        def compactor():
            try:
                for _ in range(4):
                    self.engine.compact()
                    time.sleep(0.002)
            except Exception as e:  # noqa: BLE001
                errors.append(e)

        threads = [threading.Thread(target=writer, args=(t,)) for t in range(n_threads)]
        threads += [threading.Thread(target=reader) for _ in range(3)]
        threads.append(threading.Thread(target=compactor))
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=60)
            self.assertFalse(th.is_alive(), "线程超时未结束")
        self.assertEqual(errors, [])
        self.assertEqual(accepted["n"], n_threads * per_thread)
        q = self.engine.query({"metric": "stress", "limit": 100000})
        self.assertEqual(q["count"], n_threads * per_thread)
        # 有序性
        ts = [s["ts"] for s in q["samples"]]
        self.assertEqual(ts, sorted(ts))


class FixtureRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ts-fixture-test-")
        self.out = Path(self.tmp) / "disk"
        self.manifest = build_fixture(self.out, force=True)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_recovery_report_and_repeatability(self):
        rep1 = repair_disk(self.out)
        m = self.manifest
        self.assertEqual(rep1["wal"]["truncate_offset"], m["wal"]["torn_frame_offset"])
        self.assertGreater(rep1["wal"]["bytes_removed"], 0)
        self.assertFalse(rep1["wal"]["truncated"] is False and rep1["wal"]["bytes_removed"] == 0)
        disc = {d["tx_id"] for d in rep1["discarded_transactions"]}
        self.assertEqual(disc, {10, 20, 21})
        committed = {c["tx_id"] for c in rep1["committed_transactions"]}
        self.assertEqual(committed, {1, 2, 11, 12, 13, 30, 31})
        ooo = rep1["transactions"]["out_of_order_commits"]
        self.assertTrue(any(o["tx_id"] == 12 and o["seq"] == 3 for o in ooo))
        removed = set(rep1["removed_residuals"])
        for r in m["residuals"]:
            self.assertIn(r, removed)
            self.assertFalse((self.out / r).exists())
        self.assertEqual(rep1["retained"]["max_seq"], 7)

        # 重复恢复：不再截尾、不再清残件，丢弃/保留集合一致
        rep2 = repair_disk(self.out)
        self.assertFalse(rep2["wal"]["truncated"])
        self.assertEqual(rep2["wal"]["bytes_removed"], 0)
        self.assertEqual(rep2["wal"]["truncate_offset"], m["wal"]["torn_frame_offset"])
        self.assertEqual({d["tx_id"] for d in rep2["discarded_transactions"]}, {10, 20, 21})
        self.assertEqual({c["tx_id"] for c in rep2["committed_transactions"]},
                         {1, 2, 11, 12, 13, 30, 31})
        self.assertEqual(rep2["removed_residuals"], [])

    def test_recovered_data_semantics_and_new_writes(self):
        engine = Engine.open(self.out)
        try:
            q = engine.query({"from": -10**12, "to": 10**12, "limit": 10000})
            got = {(s["metric"], tuple(sorted(s["labels"].items())), s["ts"]): s["value"]
                   for s in q["samples"]}
            expected = {
                ("cpu.usage", (("env", "prod"), ("host", "h1")), 1000): 11.0,
                ("cpu.usage", (("env", "prod"), ("host", "h1")), 3000): 30.0,
                ("cpu.usage", (("env", "prod"), ("host", "h2")), 1000): 1.0,
                ("cpu.usage", (("env", "prod"), ("host", "h2")), 2000): 2.0,
                ("cpu.usage", (("env", "prod"), ("host", "h2")), 4000): 40.0,
                ("net.rx", (("host", "h1"), ("iface", "eth0")), 500): 123.45,
            }
            self.assertEqual(got, expected)
            # 被丢弃事务的脏值绝不可见
            all_values = [s["value"] for s in q["samples"]]
            for dirty in (999.0, 888.0, 777.0, 42.0):
                self.assertNotIn(dirty, all_values)
            # mem.used 被 seq=7 墓碑整体屏蔽 -> 不是存活序列
            self.assertFalse(any(s["metric"] == "mem.used" for s in q["series"]))
            self.assertEqual(engine.next_seq, 8)

            # 恢复后同毫秒补写规则同样成立：h1@1000 当前可见 11
            dup = engine.write_samples([
                {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                 "ts": 1000, "value": 11.0}])
            self.assertTrue(dup["idempotent"])
            with self.assertRaises(Exception) as cm:
                engine.write_samples([
                    {"metric": "cpu.usage", "labels": {"host": "h1", "env": "prod"},
                     "ts": 1000, "value": 999.0}])
            self.assertEqual(cm.exception.status, 409)
            self.assertEqual(engine.next_seq, 8)
            new = engine.write_samples([
                {"metric": "cpu.usage", "labels": {"host": "h9"}, "ts": 1, "value": 1.0}])
            self.assertEqual(new["seq"], 8)
        finally:
            engine.close()


class LockSemanticsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ts-lock-")
        self.dir = Path(self.tmp) / "data"
        self.engine = Engine.open(self.dir)
        self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 1000, "value": 1.0},
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 2000, "value": 2.0},
            {"metric": "cpu", "labels": {"host": "h2"}, "ts": 1000, "value": 9.0},
        ])  # seq 1

    def tearDown(self):
        self.engine.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_create_list_release_and_errors_do_not_bump_seq(self):
        r = self.engine.create_lock({
            "lock_id": "case-1", "metric": "cpu",
            "matchers": [{"key": "host", "op": "=", "value": "h1"}],
            "from": 1000, "to": 2000})
        self.assertEqual(r["lock"]["seq"], 2)
        self.assertEqual(r["protected_visible"], 2)
        self.assertEqual(self.engine.next_seq, 3)

        lst = self.engine.list_locks()
        self.assertEqual([x["lock_id"] for x in lst["locks"]], ["case-1"])
        self.assertTrue(lst["locks"][0]["active"])

        # 重号：409 且不升序号
        with self.assertRaises(Exception) as cm:
            self.engine.create_lock({"lock_id": "case-1", "from": 0, "to": 1})
        self.assertEqual(cm.exception.status, 409)
        self.assertFalse(cm.exception.details["seq_bumped"])
        self.assertEqual(self.engine.next_seq, 3)

        # 非法区间 / 缺边界：400 且不升序号
        for bad in ({"lock_id": "x", "from": 5, "to": 1},
                    {"lock_id": "x", "from": 5},
                    {"lock_id": "x", "to": 5},
                    {}):
            with self.assertRaises(Exception) as cm:
                self.engine.create_lock(bad)
            self.assertEqual(cm.exception.status, 400, bad)
        self.assertEqual(self.engine.next_seq, 3)

        rel = self.engine.release_lock("case-1")
        self.assertEqual(rel["lock"]["release_seq"], 3)
        self.assertFalse(rel["lock"]["active"])
        # 无重叠墓碑时点本来就可见（可读证据），解锁不增加也不减少
        self.assertEqual(rel["protected_visible"], 2)
        self.assertEqual(self.engine.next_seq, 4)

        # 未知 / 已解除：409 且不升序号
        for lid, reason in (("case-1", "already_released"), ("nope", "unknown")):
            with self.assertRaises(Exception) as cm:
                self.engine.release_lock(lid)
            self.assertEqual(cm.exception.status, 409)
            self.assertEqual(cm.exception.details["reason"], reason)
            self.assertEqual(cm.exception.details["seq_bumped"], False)
        self.assertEqual(self.engine.next_seq, 4)

        self.assertEqual(self.engine.list_locks()["count"], 0)
        self.assertEqual(self.engine.list_locks({"include_released": True})["count"], 1)

    def test_defer_tombstone_then_effect_after_release(self):
        self.engine.create_lock({"lock_id": "L", "metric": "cpu",
                                 "labels": {"host": "h1"},
                                 "from": 1000, "to": 2000})  # seq2
        t = self.engine.write_tombstone({
            "metric": "cpu", "labels": {"host": "h1"},
            "from": 1000, "to": 2000})  # seq3
        self.assertEqual(t["visible_hidden"], 0)
        self.assertEqual(t["deferred_visible"], 2)
        self.assertEqual(t["defer_lock_ids"], ["L"])
        self.assertTrue(t["deferred"])

        # 暂缓期间证据仍在，且受护点遇异值整批 409 不升序号
        q = self.engine.query({"metric": "cpu", "labels": {"host": "h1"}})
        self.assertEqual(sorted(s["value"] for s in q["samples"]), [1.0, 2.0])
        before = self.engine.next_seq
        with self.assertRaises(Exception) as cm:
            self.engine.write_samples([
                {"metric": "cpu", "labels": {"host": "h1"}, "ts": 1000, "value": 3.0}])
        self.assertEqual(cm.exception.status, 409)
        self.assertEqual(self.engine.next_seq, before)

        # 头视图：受护证据仍可读（2 点），ban 解锁后墓碑立即生效
        rel = self.engine.release_lock("L")
        self.assertEqual(rel["protected_visible"], 0)
        self.assertEqual(self.engine.query({"metric": "cpu", "labels": {"host": "h1"}})["samples"], [])
        # 此后同毫秒可补写
        w = self.engine.write_samples([
            {"metric": "cpu", "labels": {"host": "h1"}, "ts": 1000, "value": 7.0}])
        self.assertEqual(w["accepted"], 1)
        q = self.engine.query({"metric": "cpu", "labels": {"host": "h1"},
                               "from": 1000, "to": 1000})
        self.assertEqual([s["value"] for s in q["samples"]], [7.0])

    def test_create_lock_does_not_revive_deleted_points(self):
        self.engine.write_tombstone({"metric": "cpu", "labels": {"host": "h1"},
                                     "from": 1000, "to": 2000})  # seq2 已生效
        r = self.engine.create_lock({"lock_id": "late", "metric": "cpu",
                                     "labels": {"host": "h1"},
                                     "from": 1000, "to": 2000})  # seq3
        self.assertEqual(r["protected_visible"], 0)
        self.assertEqual(self.engine.query(
            {"metric": "cpu", "labels": {"host": "h1"}})["samples"], [])

    def test_snapshot_view_keeps_protected_values(self):
        self.engine.create_lock({"lock_id": "L", "metric": "cpu",
                                 "labels": {"host": "h1"},
                                 "from": 1000, "to": 2000})  # seq2
        snap = self.engine.create_snapshot("pre-release")
        self.engine.write_tombstone({"metric": "cpu", "labels": {"host": "h1"},
                                     "from": 1000, "to": 2000})  # seq3 暂缓
        self.engine.release_lock("L")  # seq4 墓碑生效
        # 头视图已被屏蔽
        self.assertEqual(self.engine.query(
            {"metric": "cpu", "labels": {"host": "h1"}})["samples"], [])
        # 解锁前快照仍读受护原值，且锁在该快照视图内仍视为在用
        q = self.engine.query({"metric": "cpu", "labels": {"host": "h1"},
                               "snapshot_id": snap["id"]})
        self.assertEqual(sorted(s["value"] for s in q["samples"]), [1.0, 2.0])
        snap_locks = self.engine.list_locks({"snapshot_id": snap["id"]})
        self.assertEqual(snap_locks["count"], 1)
        self.assertTrue(snap_locks["locks"][0]["active"])

    def test_compaction_keeps_pending_tombstone_targets(self):
        self.engine.create_lock({"lock_id": "L", "metric": "cpu",
                                 "labels": {"host": "h1"},
                                 "from": 1000, "to": 2000})  # seq2
        self.engine.write_tombstone({"metric": "cpu", "labels": {"host": "h1"},
                                     "from": 1000, "to": 2000})  # seq3 暂缓
        c = self.engine.compact()
        self.assertEqual(c["pruned_versions"], 0)
        self.assertEqual(self.engine.query({"metric": "cpu",
                                            "labels": {"host": "h1"}})["count"], 2)
        # 解锁后仍受保护快照约束吗？无快照 -> 再压实即可清理
        self.engine.release_lock("L")
        c = self.engine.compact()
        self.assertGreaterEqual(c["pruned_versions"], 2)
        self.assertEqual(self.engine.query({"metric": "cpu",
                                            "labels": {"host": "h1"}})["samples"], [])

    def test_unrelated_series_not_slowed_by_released_history(self):
        # 生成大量已解除锁，确认无关序列查询结果正确（索引不扫描已解除锁）
        for i in range(50):
            self.engine.create_lock({"lock_id": f"bulk-{i}", "metric": "other",
                                     "from": 0, "to": 10})
            self.engine.release_lock(f"bulk-{i}")
        q = self.engine.query({"metric": "cpu"})
        self.assertEqual(q["count"], 3)


class LockFixtureRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="ts-lockfix-")
        self.out = Path(self.tmp) / "disk"
        self.manifest = build_lock_fixture(self.out, force=True)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_recovery_lock_state_and_repeatability(self):
        m = self.manifest
        rep1 = repair_disk(self.out)
        self.assertEqual(rep1["wal"]["truncate_offset"], m["wal"]["torn_frame_offset"])
        self.assertTrue(rep1["wal"]["truncated"])
        self.assertEqual({d["tx_id"] for d in rep1["discarded_transactions"]},
                         {10, 11, 12, 20})
        self.assertEqual({c["tx_id"] for c in rep1["committed_transactions"]},
                         {1, 2, 3, 4, 5, 6, 7, 8, 30, 31, 32})
        ooo = rep1["transactions"]["out_of_order_commits"]
        self.assertTrue(any(o["tx_id"] == 2 and o["seq"] == 2 for o in ooo))
        self.assertEqual(rep1["retained"]["max_seq"], 12)
        removed = set(rep1["removed_residuals"])
        for r in m["residuals"]:
            self.assertIn(r, removed)
            self.assertFalse((self.out / r).exists())

        rep2 = repair_disk(self.out)
        self.assertFalse(rep2["wal"]["truncated"])
        self.assertEqual(rep2["removed_residuals"], [])
        self.assertEqual({c["tx_id"] for c in rep2["committed_transactions"]},
                         {1, 2, 3, 4, 5, 6, 7, 8, 30, 31, 32})

    def test_recovered_lock_view_and_snapshot(self):
        engine = Engine.open(self.out)
        try:
            self.assertEqual(engine.next_seq, 13)
            locks = {l["lock_id"]: l for l in
                     engine.list_locks({"include_released": True})["locks"]}
            self.assertEqual(set(locks), {"L-case", "L-open", "L-seg"})
            self.assertFalse(locks["L-case"]["active"])
            self.assertEqual(locks["L-case"]["release_seq"], 4)
            self.assertTrue(locks["L-open"]["active"])
            self.assertTrue(locks["L-seg"]["active"])
            self.assertNotIn("L-ghost", locks)

            def key(s):
                return (s["metric"], tuple(sorted(s["labels"].items())),
                        s["ts"], s["value"])

            head = sorted(key(s) for s in engine.query(
                {"from": -10**9, "to": 10**9, "limit": 10000})["samples"])
            expected_head = sorted(key(s) for s in self.manifest["expected"]["head_visible_samples"])
            self.assertEqual(head, expected_head)
            self.assertNotIn(777.0, [x[3] for x in head])

            snap = sorted(key(s) for s in engine.query(
                {"from": -10**9, "to": 10**9, "limit": 10000,
                 "snapshot_id": "snap-fixture"})["samples"])
            expected_snap = sorted(key(s) for s in self.manifest["expected"]["snapshot_visible_samples"])
            self.assertEqual(snap, expected_snap)
        finally:
            engine.close()


class HttpApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="ts-http-")
        cls.engine = Engine.open(Path(cls.tmp) / "data")
        cls.httpd = build_server(cls.engine, "127.0.0.1", 0)
        cls.port = cls.httpd.server_address[1]
        cls.base = f"http://127.0.0.1:{cls.port}"
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.engine.close()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def req(self, method, path, body=None):
        return http_request(self.base, method, path, body)

    def test_health_and_root(self):
        st, body = self.req("GET", "/healthz")
        self.assertEqual(st, 200)
        self.assertTrue(body["ok"])
        st, body = self.req("GET", "/")
        self.assertEqual(st, 200)
        self.assertIn("/api/v1/write", body["endpoints"])

    def test_full_http_flow(self):
        st, w = self.req("POST", "/api/v1/write", {"samples": [
            {"metric": "gw.latency", "labels": {"gateway": "g1", "route": "/a"},
             "ts": 1000, "value": 12.5},
            {"metric": "gw.latency", "labels": {"gateway": "g2"},
             "ts": 1000, "value": 8.0},
        ]})
        self.assertEqual(st, 200, w)
        self.assertEqual(w["seq"], 1)
        self.assertEqual(w["accepted"], 2)

        # 冲突 -> 409
        st, e = self.req("POST", "/api/v1/write", {"samples": [
            {"metric": "gw.latency", "labels": {"gateway": "g1", "route": "/a"},
             "ts": 1000, "value": 999}]})
        self.assertEqual(st, 409)
        self.assertEqual(e["error"], "value_conflict")
        self.assertFalse(e["details"]["seq_bumped"])

        # 幂等重试
        st, w = self.req("POST", "/api/v1/write", {"samples": [
            {"metric": "gw.latency", "labels": {"gateway": "g1", "route": "/a"},
             "ts": 1000, "value": 12.5}]})
        self.assertEqual(st, 200)
        self.assertTrue(w["idempotent"])

        # 快照先于墓碑
        st, s = self.req("POST", "/api/v1/snapshots", {"name": "http-snap"})
        self.assertEqual(st, 201, s)
        sid = s["id"]

        # 墓碑：gateway=g1 闭区间
        st, t = self.req("POST", "/api/v1/tombstones", {
            "metric": "gw.latency",
            "matchers": [{"key": "gateway", "op": "=", "value": "g1"}],
            "from": 1000, "to": 1000})
        self.assertEqual(st, 201, t)
        self.assertEqual(t["tombstone"]["seq"], 2)

        # 头查询只剩 g2
        st, q = self.req("POST", "/api/v1/query", {
            "metric": "gw.latency", "from": 0, "to": 5000, "order": "asc"})
        self.assertEqual(st, 200)
        self.assertEqual([s["labels"]["gateway"] for s in q["samples"]], ["g2"])
        self.assertEqual(q["alive_series"], 1)

        # 旧快照读原值
        st, qold = self.req("POST", "/api/v1/query", {
            "metric": "gw.latency", "snapshot_id": sid})
        self.assertEqual(st, 200)
        self.assertEqual(len(qold["samples"]), 2)
        self.assertTrue(any(s["value"] == 12.5 for s in qold["samples"]))

        # 快照列表 / 详情 / 关闭
        st, lst = self.req("GET", "/api/v1/snapshots")
        self.assertEqual(st, 200)
        self.assertTrue(any(x["id"] == sid for x in lst["snapshots"]))
        st, detail = self.req("GET", f"/api/v1/snapshots/{sid}")
        self.assertEqual(st, 200)
        self.assertEqual(detail["snapshot"]["id"], sid)
        st, closed = self.req("DELETE", f"/api/v1/snapshots/{sid}")
        self.assertEqual(st, 200, closed)
        st, _ = self.req("GET", f"/api/v1/snapshots/{sid}")
        self.assertEqual(st, 404)

        # 压实 + 统计 + 恢复报告端点
        st, c = self.req("POST", "/api/v1/compact", {})
        self.assertEqual(st, 200, c)
        self.assertIn("checkpoint", c)
        st, stats = self.req("GET", "/api/v1/stats")
        self.assertEqual(st, 200)
        self.assertGreaterEqual(stats["series_count"], 2)
        st, rep = self.req("GET", "/api/v1/recovery-report")
        self.assertEqual(st, 200)

        # GET /api/v1/series 查询参数
        st, qs = self.req("GET", "/api/v1/series?metric=gw.latency&from=0&to=5000")
        self.assertEqual(st, 200)
        self.assertGreaterEqual(qs["alive_series"], 1)

    def test_lock_http_flow(self):
        # 建锁
        st, lk = self.req("POST", "/api/v1/locks", {
            "lock_id": "http-case", "metric": "gw.latency",
            "matchers": [{"key": "gateway", "op": "=", "value": "g2"}],
            "from": 0, "to": 5000})
        self.assertEqual(st, 201, lk)
        self.assertTrue(lk["lock"]["active"])
        # 重号 -> 409
        st, e = self.req("POST", "/api/v1/locks", {
            "lock_id": "http-case", "from": 0, "to": 1})
        self.assertEqual(st, 409)
        self.assertEqual(e["error"], "lock_conflict")
        # 非法区间 -> 400
        st, e = self.req("POST", "/api/v1/locks", {"lock_id": "x", "from": 9, "to": 1})
        self.assertEqual(st, 400)
        # 列表 / 详情
        st, lst = self.req("GET", "/api/v1/locks")
        self.assertEqual(st, 200)
        self.assertTrue(any(x["lock_id"] == "http-case" for x in lst["locks"]))
        st, d = self.req("GET", "/api/v1/locks/http-case")
        self.assertEqual(st, 200)
        self.assertEqual(d["lock"]["lock_id"], "http-case")
        # 解锁 / 再解锁 409
        st, rel = self.req("DELETE", "/api/v1/locks/http-case")
        self.assertEqual(st, 200, rel)
        self.assertFalse(rel["lock"]["active"])
        st, e = self.req("DELETE", "/api/v1/locks/http-case")
        self.assertEqual(st, 409)
        st, e = self.req("DELETE", "/api/v1/locks/never")
        self.assertEqual(st, 409)
        st, _ = self.req("GET", "/api/v1/locks/http-case")
        self.assertEqual(st, 404)

    def test_bad_requests_and_404(self):
        st, b = self.req("POST", "/api/v1/write", {"samples": []})
        self.assertEqual(st, 400)
        # 非法 JSON
        req = urllib.request.Request(
            self.base + "/api/v1/write", data=b"{bad", method="POST",
            headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=10)
            self.fail("应当 400")
        except urllib.error.HTTPError as e:
            self.assertEqual(e.code, 400)
        st, b = self.req("GET", "/api/v1/nope")
        self.assertEqual(st, 404)
        st, b = self.req("POST", "/api/v1/tombstones",
                         {"matchers": [{"key": "k", "op": "~", "value": "v"}]})
        self.assertEqual(st, 400)


if __name__ == "__main__":
    unittest.main(verbosity=2)
