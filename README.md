# Memcached Slab Rebalance Validator

面向 memcached slab 页面重分配与滚动重启竞态的**纯 Python 标准库确定性校验器**。
它把多租户 key 身份、CAS 世代、slab 页面所有权、读快照、跨节点复制、LRU
状态传播、滚动重启、有界内存和 SLO 建模为可执行状态机，并同时提供安全参考
实现与故意保留缺陷的 legacy 负向对照。

本项目不连接真实 memcached、不发送网络包，也不执行真实进程重启；逻辑时钟、
模型字节和固定种子用于稳定复现题面协议顺序与资源账本错误。

## 一键验证

```bash
python3 --version          # 需要 Python 3.10+，开发环境为 Python 3.14
./run_checks.sh
```

`run_checks.sh` 依次执行：

1. `python3 -m compileall` 编译包与测试；
2. `python3 -m unittest discover -s tests`，当前为 **27/27 测试通过**；
3. 严格验收，生成
   `artifacts/memcached-slab-rebalance-report.json`，当前标准 profile 为
   **69/69 检查通过**；
4. 生成安全主场景 `artifacts/memcached-slab-demo.json`；
5. 生成 legacy 负向对照 `artifacts/memcached-slab-legacy-incident.json`；
6. 运行 32 个确定性混沌种子并生成
   `artifacts/memcached-slab-chaos.json`。

常用命令：

```bash
python3 -m unittest discover -s tests -v
python3 -m memcached_slab_rebalance_validator acceptance --quick --strict
python3 -m memcached_slab_rebalance_validator acceptance \
  --strict --output artifacts/memcached-slab-rebalance-report.json
python3 -m memcached_slab_rebalance_validator demo
python3 -m memcached_slab_rebalance_validator legacy --seed 80341
python3 -m memcached_slab_rebalance_validator chaos --cases 32 --steps 24
python3 -m memcached_slab_rebalance_validator benchmark --operations 12000
python3 -m memcached_slab_rebalance_validator probe
python3 validate.py acceptance --quick --strict
python3 run_acceptance.py
```

## 复现的故障链

`legacy.py` 中的 `BuggyLegacyCache` 故意使用裸 key、可变页面缓冲、双 slab
成员关系、可信旧页面句柄和携带完整值的 LRU 报告。负向对照确定性复现 7 类问题：

- `DUAL_SLAB_CLASS_OWNERSHIP`：同一页面在重平衡中同时属于 `slab-64` 与
  `slab-256`；
- `RETURNED_HIT_CORRUPTED_BY_PAGE_CLEAR`：已返回的 `memoryview` 引用页面
  缓冲，页面清零后读到 40 个零字节；
- `CROSS_TENANT_RAW_KEY_LEAK`：旧租户用裸 `shared-key` 读到回收页面上新租户
  `tenant-beta` 的值；
- `OLD_CAS_OVERWRITES_REINCARNATED_VERSION`：旧 CAS 经旧页面句柄覆盖新租户/
  新生命周期版本；
- `STALE_LRU_RESURRECTS_EXPIRED`：另一节点上报的 LRU 报告携带完整条目，使已
  过期 key 复活；
- `STALE_REPLICATION_OVERWRITES_NEW`：迟到的旧复制消息不比较 CAS，覆盖
  `replica-new-v2`；
- `UNBOUNDED_CACHE_STATE`：legacy 审计/记录结构只追加，没有容量上限。

最新负向报告中，legacy 最终值分别为
`late-cas-overwrites-new-tenant`、`expired-cache-payload` 和
`replica-late-old-v1`，证明缺陷可复现。

## 安全协议

### 1. 租户作用域与单调版本

每个缓存身份是 `KeyId(tenant_id, namespace, key)`，不是裸字符串。每个 key 维护：

- `lifecycle_id`：key 被驱逐/过期/删除后重新创建时递增；
- `version`：同一 key 内单调递增，跨生命周期也不复用；
- `cas`：集群级单调 CAS，永不复用；
- `CasFence`：即使条目已离开页面或被驱逐，仍保留当前 CAS/生命周期/状态栅栏。

CAS 请求依次校验节点 epoch、key 存活状态、生命周期、页面世代、预期版本和
预期 CAS。任何旧页面、旧生命周期或旧 CAS 都在写入前返回
`STALE_PAGE_FENCE`、`STALE_LIFECYCLE` 或 `CAS_MISMATCH`。

主场景验证：旧租户 `shared-key` 的 v1 命中快照在页面清零后仍为
`old-shared-v1`；当前 v2 不被迟到 CAS 覆盖；新租户同裸 key 只看到
`new-tenant-beta-v1`。驱逐后重建的 `cycle-key` 获得 `lifecycle_id=2`、
`version=3` 和更高 CAS，旧 CAS 与旧页世代均被拒绝。

### 2. 单所有权 slab 重平衡

`SlabAllocator` 为每个页面维护唯一 `class_id` 和唯一成员集合。安全重平衡流程为：

1. 规划有界 `RebalanceJob`，记录源页、源 class、目标 class 和源世代；
2. 在节点锁内将源页置为 `REBALANCING`，禁止新分配；
3. 将每个 `EntryMarker` 原子移动到源 class 的另一活动页面，保持 marker、
   key、version、CAS 不变并更新索引；
4. 确认源页无 marker，保留所有已返回读快照；
5. 清零源页并记录 `zero_count` 与字节数；
6. 从旧 class 成员集合移除页面，原子设置新 class、`generation += 1`、
   状态恢复 `ACTIVE`，再加入目标 class。

因此不存在“同时属于两个 slab class”的中间所有权状态；重分类后的页面世代
变化会使旧页面句柄失效。主场景的 16 个迁移 marker 模型耗时约 6.35 ms，
真实墙钟约 0.3 ms；并发压力中的单次重平衡墙钟也远低于 5000 ms。

### 3. 读快照与清零隔离

`CacheNode.get()` 在锁内复制 `bytes(entry.value)`，创建带字节预算的
`ReadLease` 和不可变 `CacheHit`。调用方持有的命中值不引用 slab 页面缓冲；
即使重平衡随后清零旧页面，已经返回的内容保持不变。压力测试工作线程每次读取后
立即释放 lease，确定性主场景则故意保留旧命中直到清零之后再断言。

### 4. LRU 与复制的状态边界

- `LRU_REPORT` 只允许更新现有 `LIVE` 条目的 `last_access_tick` 和
  `access_count`，并且必须匹配 `(cas, version, lifecycle_id)`。
- LRU 消息中的 `value` 字段被忽略；key 不存在、已过期、已驱逐、已 tombstone
  或身份不匹配时计入 `stale_lru_rejected`。
- `ENTRY_UPSERT`/`INVALIDATE` 按单调 CAS 应用；旧消息返回
  `stale_cas`，不能删除或覆盖新版本。
- 集群复制默认同步投递到在线副本；也支持有界 inbox 队列和种子混沌中的乱序/
  迟到消息。

### 5. 滚动重启与对账

`CacheCluster.restart_node()` 将旧节点标记为 `RESTARTING` 并关闭，然后以
`epoch + 1` 创建新节点。新节点从健康 peer 的索引中按每个 key 的最高 CAS
选择未过期条目并重建。重启后旧 LRU 报告因身份/栅栏缺失被拒绝；顺序重启
`cache-b`、`cache-c`、`cache-a` 后，`cluster.validate()` 没有节点不变量或
CAS 分歧。

### 6. 并发、混沌和 SLO

- `stress.py` 使用真实 `threading.Thread` 和循环竞争；标准验收运行 2 轮、
  每轮 8 线程，在读/CAS 流量中执行真实重平衡。
- `chaos.py` 对 32 个固定种子执行随机写入、读取、CAS、过期、乱序复制、
  LRU 交换、重平衡、删除和节点重启，每 4 步及结束时校验集群不变量。
- `performance.py` 提供可复现成本模型和真实安全路径探针。默认模型结果：
  吞吐安全/基线比约 **0.8964**（门槛 `>= 0.75`），P99 比约 **1.0944**
  （增幅约 **9.44%**，门槛 `<= 1.15`）。真实探针执行 1536 次混合操作，
  无不变量违规且总墙钟约 15 ms。

### 7. 真实内存上限

`MemoryLimits` 为所有长期状态设置硬容量和模型字节预算：

| 结构 | 默认数量上限 | 模型字节上限 |
| --- | ---: | ---: |
| slab 页面 | 64 | 262,144 B（64 × 4096） |
| 条目标记 | 512 | 65,536 B（512 × 128） |
| CAS 状态 | 1,024 | 131,072 B（1,024 × 128） |
| 重平衡作业队列 | 32 | 16,384 B（32 × 512） |
| 读租约 | 256 | 65,536 B 基础预算 + 快照大小 |
| 复制 inbox | 2,048 | 524,288 B |
| LRU 报告环 | 1,024 | 131,072 B |
| 审计事件环 | 2,048 | 196,608 B |

队列和 map 溢出会抛出 `CapacityExceeded` 并增加拒绝计数；slab 页/标记预算
不足时安全路径先尝试 LRU 驱逐或分配新页，仍不足则 fail-closed。验收逐类别
检查 `entries <= entry_limit` 且 `bytes <= byte_limit`。

## 代码结构

- `memcached_slab_rebalance_validator/models.py`：身份、条目、CAS 栅栏、页面、
  读租约、消息和作业模型。
- `memcached_slab_rebalance_validator/bounded.py`：有界队列、硬上限 map、
  环形缓冲和内存预算。
- `memcached_slab_rebalance_validator/slab.py`：slab class/page/marker 分配、
  清零、单成员重分类和成员校验。
- `memcached_slab_rebalance_validator/engine.py`：安全节点、CAS、读快照、
  复制/LRU、集群重启和重平衡编排。
- `memcached_slab_rebalance_validator/scenarios.py`：题面主故障链和 16 项场景
  检查。
- `memcached_slab_rebalance_validator/legacy.py`：故意有缺陷的负向对照。
- `memcached_slab_rebalance_validator/chaos.py`：种子混沌套件。
- `memcached_slab_rebalance_validator/stress.py`：真实线程压力。
- `memcached_slab_rebalance_validator/performance.py`：SLO 成本模型和墙钟探针。
- `memcached_slab_rebalance_validator/acceptance.py`：JSON 验收门和报告。
- `memcached_slab_rebalance_validator/cli.py`、`__main__.py`：命令行入口。
- `tests/`：27 个 `unittest` 回归测试。

## 验收报告

`artifacts/memcached-slab-rebalance-report.json` 包含 69 项检查、需求布尔门、
主场景证据、legacy 负向对照、SLO 指标、并发结果、16 个混沌种子结果和各节点
内存账本。`artifacts/memcached-slab-chaos.json` 包含 32 个混沌种子的详细
动作计数与不变量结果。

该校验器验证的是协议状态机和确定性性能模型；若要评估真实 memcached 部署的
RSS、网络延迟和内核页行为，还需在目标环境中运行实际负载与 `memcached`
重平衡日志对照。
