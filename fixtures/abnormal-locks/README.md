# 内置异常盘面 `abnormal-locks/`（取证保留锁）

由 `tsstore.fixture.build_lock_fixture` 以固定种子（20261210）与固定字节布局
生成的**原始异常盘面**，专门覆盖取证保留锁相关异常；可用命令重新生成：

```bash
python3 -m tsstore.cli fixture --out ./fixtures/abnormal-locks --kind locks --force
```

## 直接恢复这份盘面

```bash
# 建议先复制再恢复，保持本目录原始异常态
cp -r fixtures/abnormal-locks /tmp/abnormal-locks
python3 -m tsstore.cli recover --data-dir /tmp/abnormal-locks --json

# 恢复后起服务核验锁态 / 头视图 / 快照视图
python3 -m tsstore.cli serve --data-dir /tmp/abnormal-locks --port 8081
curl -s http://127.0.0.1:8081/api/v1/locks
```

## 盘面中的异常与确定性期望

机器可读清单见 `FIXTURE.json`。摘要：

| 异常 | 位置 | 恢复行为 |
| --- | --- | --- |
| 锁 / 墓碑乱序提交 | COMMIT 文件序 `seq=1,3,2,4`（锁 seq=2 晚于墓碑 seq=3 提交） | 全部接受；重放按 seq 重排，墓碑被更早的锁暂缓，解锁后生效序号 `max(3,4)=4` |
| 未提交建锁 | tx=10 的 `L-ghost`（无 COMMIT） | 事务丢弃，锁态不出现 `L-ghost` |
| 未提交解锁 | tx=11 对 `L-open` 的 UNLOCK（无 COMMIT） | 事务丢弃，`L-open` 保持在用 |
| 未提交脏样本 | tx=12 的 `value=777` | 事务丢弃，永不可见 |
| WAL 尾半写帧 + 杂散字节 | `wal/wal.log` 截断偏移 `1455` | 截断并报告 `truncate_offset=1455`、`bytes_removed=51` |
| 压实临时残件 | `segments/tmp/compact-deadbeef.dat.tmp`、`segments/compact-residual-000002.tmp`、`meta/state.json.tmp` | 全部清除并列入 `removed_residuals` |
| 合法已封段 | `segments/seg-000001-lockfixture.dat`（在用锁 `L-seg` 暂缓其后的墓碑） | 合并保留，`L-seg` 在用、其墓碑保持暂缓 |
| 固定快照清单 | `snapshots/snap-fixture/snapshot.json`（边界 `seq=3`，解锁之前） | 快照视图仍读受护原值（h1@1000=10.0、h1@2000=20.0、h2@1000=5.0） |

恢复后：

- 锁态：`L-case`（seq=2，已解除 release_seq=4）、`L-open`（在用）、`L-seg`（在用）；
- 头视图 4 条可见样本：`cpu.usage h1@1000=11.0`（解锁后同毫秒补写）、
  `cpu.usage h2@1000=5.0`、`cpu.usage h3@500=50.0`（`L-open` 保护）、
  `net.rx h1/eth0@500=123.45`（`L-seg` 保护）；
- `max_seq=12`，新写入序号从 13 开始；
- 第二次恢复不再截断 / 清残，事务与锁态完全一致（重复恢复一致）。
