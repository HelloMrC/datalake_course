# Module 19 · 生产化要点：维护、性能、可靠性、安全

> Part VIII · 生产化与选型 · 第 1 模块
> 与上下游契约：上承 M6/M7（Iceberg v3 / Lance 表格式）与 M11/M12（Catalog 与三范式），下接 M20（选型决策框架）。本模块回答"协议走通之后怎么稳定跑在 PB 级数据上"。

## 开篇 Why（约 350 字）

把 Iceberg 表从 demo 跑到生产，不是"协议装好就完事"。一张 Iceberg 表在协议层是 `metadata.json + Manifest List + Manifest + Data/Delete File + Puffin` 五层元数据；但生产线上真正决定可用性的，是四组"非功能性能力"：

1. **维护（Maintenance）**——否则小文件爆炸、metadata.json 膨胀、garbage file 累积，半年内从 100ms 查询退化到 30s。
2. **性能（Performance）**——否则 plan 走得动但 scan 走不动，10TB 扫描变成全表扫，BI 报表超 SLA。
3. **可靠性（Reliability）**——否则 schema 演化、partition 演化、并发 commit 冲突把表写坏；OCC retry 风暴让流式入湖挂掉。
4. **安全（Security）**——否则 PII 数据裸奔在 S3 上，审计过不了；列级加密、表级 key、RBAC 全缺。

Iceberg 的设计哲学是"把 Hive 难做好的事情做成协议"——`expire_snapshots`、`rewrite_data_files`、`rewrite_manifests`、`remove_orphan_files` 这四件套写进了官方文档的 "Recommended Maintenance" 段 [iceberg-maintenance-docs]。但维护调度策略、性能 knob、并发恢复参数、加密方案选择，spec 只给"应当"，落地选什么、按什么频率跑，本模块给出工程结论。

## 主体 How

### 1. 维护任务四件套

Iceberg 官方把维护动作分两类：**Recommended**（必跑）和 **Optional**（按需）[iceberg-maintenance-docs]。这是协议级"红绿灯"。

```mermaid
flowchart LR
  subgraph Write["写入侧（持续）"]
    A[Append / Upsert / Delete] --> S[新 Snapshot]
    S --> M[新 Manifest List]
    M --> MF[新 Manifest]
    MF --> DF[新 Data / Delete File]
    DF --> O[对象存储]
  end
  subgraph Maint["Maintenance（周期任务）"]
    E1[expire_snapshots]
    E2[remove_orphan_files]
    E3[rewrite_data_files<br/>compaction]
    E4[rewrite_manifests]
    E5[rewrite_position_deletes<br/>v3: DV merge]
  end
  O --> Maint
  Maint -->|清理| O
  Maint -->|合并| O
```

#### 1.1 expire_snapshots——保留窗口与删除链

每次写产生一个新 snapshot；snapshot 累积占用 metadata 空间，旧 snapshot 引用的 data file 不能被 GC。`expire_snapshots` 干两件事：

- 从 `metadata.json` 的 `snapshots` 数组移除超过保留窗口的 snapshot 引用；
- 删除只被这些过期 snapshot 引用、不再被任何保留 snapshot 引用的 data file / manifest / puffin 文件。

**保留窗口**由三个表属性共同决定 [iceberg-configuration-spec]：

| 属性 | 默认 | 含义 |
|---|---|---|
| `history.expire.max-snapshot-age-ms` | 432000000（5 天） | snapshot 最大保留时长 |
| `history.expire.min-snapshots-to-keep` | 1 | snapshot 最少保留个数 |
| `history.expire.max-ref-age-ms` | `Long.MAX_VALUE` | 非 main 分支的 ref 最大保留时长（main 永不自动过期） |

**调度建议**：流式入湖表（分钟级 commit）每日跑一次；批量表（日级 commit）每周一次。**不要把保留窗口压到比"最长事务 + time-travel 需求"还短**——否则正在进行的长查询读不到对应 snapshot，会报 `Cannot find snapshot`。

```sql
-- Spark 系统过程调用
CALL catalog.system.expire_snapshots(
  'db.events',
  TIMESTAMP '2026-06-01 00:00:00'
);
```

#### 1.2 rewrite_data_files——小文件合并（compaction）

流式入湖的最痛点：每个 micro-batch 写一批小文件，一周下来一张分区几十万小文件，scan planning 虽快但 file open cost 拖垮 scan。**`rewrite_data_files`** 是 Spark Action `SparkActions.get().rewriteDataFiles(table)`，把多个小文件 bin-pack 成大文件 [iceberg-maintenance-docs]。

关键参数（Spark 过程调用层面）：

| 参数 | 默认 | 推荐 |
|---|---|---|
| `target-file-size-bytes` | `write.target-file-size-bytes` = 536870912（512MB）[iceberg-configuration-spec] | 256-512MB（S3 上 256MB 友好） |
| `min-input-bytes` | 估的小文件下限 | 50MB（小于此值的文件才参与合并） |
| `max-file-group-size-bytes` | 1GB × 100 | 控制 single task 处理量 |
| `partial-progress.enabled` | false | 大表上设 true，让 group 内部可以分批 commit |

**调度**：分区级别按文件数触发，不要全表扫一遍。一个好用模式：先 `SELECT partition, count(*) FROM db.events.files GROUP BY partition HAVING count(*) > 1000` 找出热点分区，再用 `filter =>` 参数只 compaction 这些分区。

```python
SparkActions.get() \
  .rewriteDataFiles(table) \
  .filter(Expressions.equal("dt", "2026-06-28")) \
  .option("target-file-size-bytes", str(512 * 1024 * 1024)) \
  .execute()
```

#### 1.3 rewrite_manifests——manifest 合并

manifest 是 data file 的索引粒度。一个 manifest 通常 8MB 量级（`commit.manifest.target-size-bytes` 默认 8388608）[iceberg-configuration-spec]。写得多但 manifest 不合并，会出现"manifest list 里上千个 manifest"——plan 阶段要打开上千个文件读 manifest。

```sql
CALL catalog.system.rewrite_manifests(
  'db.events',
  /* rewrite_if */ 'file_size_in_bytes < 10485760'
);
```

**触发条件**：`manifests` 元数据表里记录数 > 几千；或 `rewrite_manifests` 的 `rewriteIf` 谓词匹配到小 manifest。

#### 1.4 remove_orphan_files——删除孤儿文件

失败任务残留的 `.parquet` / `.avro` 文件，不在任何 snapshot 引用中。默认保留窗口 **3 天**——这是协议级安全边界 [iceberg-maintenance-docs]：

> "It is dangerous to remove orphan files with a retention interval shorter than the time expected for any write to complete because it might corrupt the table if in-progress files are considered orphaned and are deleted."

**绝对不要**把 `older_than` 设成 1 小时之类。3 天是底线。S3 上还有一个坑：路径字符串比较，HDFS 改 authority 后老路径不匹配，会误删——`RemoveOrphanFiles` 用 string 比对路径，**迁移存储后必须先验证 metadata 表里 path 与 list 结果一致**再跑 [iceberg-maintenance-docs]。

#### 1.5 metadata.json 自身清理

`metadata.json` 也是文件，老版本默认保留 100 个（`write.metadata.previous-versions-max = 100`），不自动删 [iceberg-configuration-spec]。流式高频 commit 表必须打开：

```
write.metadata.delete-after-commit.enabled = true
write.metadata.previous-versions-max = 20
```

注意：开了之后只删"在 metadata-log 里被追踪的"老文件；不在追踪列表里的 orphan metadata 文件还得靠 `remove_orphan_files` 收尾 [iceberg-maintenance-docs]。

#### 1.6 维护调度策略（一张表配一个 cron）

| 表类型 | 频率 | 任务 |
|---|---|---|
| 流式入湖（分钟级 commit） | 每日 | `rewrite_data_files` + `expire_snapshots` + `remove_orphan_files`（7 天 older_than） |
| 批量入湖（日级 commit） | 每周 | `rewrite_data_files` + `expire_snapshots` |
| 历史归档表 | 每月 | `expire_snapshots` + `remove_orphan_files` |
| MoR 高频 upsert 表 | 每日 | 额外跑 `rewrite_position_deletes`（v3）或 `rewrite_delete_files` |

### 2. 性能：sort order、z-order、caching、任务切分

#### 2.1 sort order——写时排序

Iceberg spec 允许表声明 `sort-orders`，每个 data file 在 manifest 里带 `sort_order_id` [iceberg-spec-source §sort-orders]。写时按 sort order 排好，读时利用 min/max 跳过非命中文件——这是**不增加任何索引开销**的免费午餐。

```sql
ALTER TABLE db.events
WRITE ORDERED BY (event_type, ts);
```

**列顺序选择原则**：
- 第一列选"高频过滤且基数中等"的列（如 `event_type` 几十种）；
- 第二列选"范围过滤"列（如 `ts`）；
- 不要把高基数列（`user_id`）放第一——会让每个文件 min/max 区间极窄，反而失去数据跳过价值，且写时排序成本高。

#### 2.2 z-order——多列局部性

线性 sort 的硬伤：第一列以外的列基本失去 min/max 过滤效果。**z-order** 把多列交错编码，让任意一列的过滤都能跳过大部分文件 [dremio-z-ordering-blog]。

```sql
-- Spark 4.0+ zorder
CALL catalog.system.rewrite_data_files(
  'db.events',
  options => map('sort-order', 'zorder(event_type, user_id, ts)')
);
```

**何时用 z-order**：查询模式是多维度过滤（"event_type = X AND user_id = Y AND ts BETWEEN ..."），典型场景是 OLAP 多 drill-down、RAG 元数据过滤。**何时不用**：单列过滤主导（如纯时序表 `WHERE ts BETWEEN ...`），线性 sort 更高效；高基数列（>100 万 distinct）参与 z-order 会让编码效率下降，应该先 `truncate` 或 `bucket`。

#### 2.3 caching 与 affinity scheduling

Iceberg 引擎层 caching 三层：

1. **metadata cache**——`metadata.json` + manifest list + manifest 在 client 端常驻；引擎级缓存（如 Trino 的 `iceberg.metadata-cache.enabled`）；
2. **data cache**——Parquet footer / row group 在 executor 内存（Trino `cache.enabled=true`、Spark `spark.sql.parquet.enableVectorizedReader` 配合 `iceberg.data-cache`）；
3. **affinity scheduling**——同一文件多次访问时绑定到同一 executor，cache 命中率提升；Spark 3.5+ / Trino 4xx 支持。

对象存储的"亲和"层面：S3 上把 frequently-queried partition 用 prefix 隔离，避免 LIST 风暴；S3 Tables（2024-12 GA）[aws-s3-tables-blog] 把 Iceberg 表做成原生资源，内置 compaction + snapshot GC，省掉自建调度。

#### 2.4 任务切分：split open、combine split、worker 并发

scan 阶段把 data file 切成可并行的 split。关键表属性 [iceberg-configuration-spec]：

| 参数 | 默认 | 含义 |
|---|---|---|
| `read.split.target-size` | 134217728（128MB） | 合并小 split 目标大小 |
| `read.split.metadata-target-size` | 33554432（32MB） | metadata split 合并目标 |
| `read.split.planning-lookback` | 10 | 合并时考虑的 bin 数 |
| `read.split.open-file-cost` | 4194304（4MB） | 打开文件的估计代价，作为最小权重 |

**调优经验**：小文件多时调小 `open-file-cost`（让 split 合并更激进）；大文件少时调大 `target-size`（让单个 task 多读一些）。

### 3. 可靠性：schema / partition evolution、并发冲突恢复

#### 3.1 schema evolution——column ID 机制

Iceberg 用 **column ID** 而非 column name 标识列 [iceberg-spec-source §schema-evolution]。`RENAME COLUMN` 只改 metadata 里的 name 字段，data file 不动——Hive 时代"改名导致历史数据对不上"的坑被根除 [lakehouse-wiki__iceberg]。

| 操作 | 元数据动作 | 历史数据 |
|---|---|---|
| ADD COLUMN | metadata 新增 field + 分配新 ID | 老文件读 null |
| DROP COLUMN | metadata 标记 deleted | 老文件忽略该列 |
| RENAME COLUMN | metadata 改 name，ID 不变 | 老文件按 ID 仍可读 |
| Widen type（int→long） | metadata 改 type | 老文件按新类型读，安全 |
| Narrow type | 不允许 | — |

**陷阱：字段重命名 + 模式 resolution**。如果用 Avro schema resolution（跨 schema 读取），重命名要确保 `field-id` 一致；Iceberg v3 spec 要求所有列都有 `field-id`，旧 v1 表升级时务必先跑 `upgrade_to_v2` / `upgrade_to_v3`。

#### 3.2 partition evolution——隐藏分区变更

Iceberg 的"隐藏分区"让物理 partition spec 与 SQL 解耦 [iceberg-spec-source §partition-evolution]。变更 partition spec 不重写历史数据，老数据继续按老 spec 查询，新数据按新 spec 写。

```sql
-- 老表按 days(ts) 分区，改成 hours(ts)
ALTER TABLE db.events
REPLACE PARTITION FIELD days(ts) WITH hours(ts);
```

**陷阱**：partition 演化后，老分区的数据没有按新 spec 物理布局——查询时引擎知道要双重 pruning（先按老 spec、再按新 spec），但只在新分区上的过滤才能享受新 spec 的精度。**强烈建议**演化后立刻对老分区跑一次 `rewrite_data_files` 做 backfill（spec 不强制，工程上必须）。

#### 3.3 并发冲突恢复：OCC retry

Iceberg commit 是 **optimistic concurrency + atomic swap** [iceberg-spec-source §optimistic-concurrency]。流程：

1. Writer A 基于 snapshot S0 写新文件、构造新 metadata.json；
2. A 向 Catalog 发 CAS（"S0 → S1"）；
3. 若失败（B 已经把 S0 → S1 了），A 读 S1、按 **retry validation 规则** 重放自己的 actions 到 S1 上、再 CAS S1 → S2；
4. 最多重试 `commit.retry.num-retries`（默认 4）次 [iceberg-configuration-spec]。

**retry validation 规则**[iceberg-spec-source §commit-conflict-resolution]：

| 操作 | retry 条件 |
|---|---|
| Append | 无要求，永远可 retry |
| Replace（compaction / format 改） | 被删的文件还在表中 |
| Delete by expression | 永远可 retry |
| Schema / partition spec 变更 | schema 在 base 与 current 间未变 |

**调优**：

| 参数 | 默认 | 推荐（高并发场景） |
|---|---|---|
| `commit.retry.num-retries` | 4 | 8-10 |
| `commit.retry.min-wait-ms` | 100 | 50 |
| `commit.retry.max-wait-ms` | 60000 | 30000 |
| `commit.retry.total-timeout-ms` | 1800000（30min） | 600000（10min，快速 fail） |

**避免冲突风暴的根本方法**：不要让多个 writer 同时写同一分区。要么用 partition 隔离 writer、要么改成 Paimon changelog 模式（一个 writer 串行化）、要么用 branch 写再 fast-forward。

### 4. 安全：表加密、列加密、ACL

#### 4.1 v3 表级 Encryption Keys

Iceberg v3 spec 在 table metadata 引入 `encryption-keys` 列表 [iceberg-spec-source §encryption-keys]：

```
| v3 字段 | 类型 | 含义 |
|---|---|---|
| key-id | string | key 标识 |
| encrypted-key-metadata | string (base64) | 加密后的 key 元数据，格式由 KMS provider 决定 |
| encrypted-by-id | string (optional) | 用哪个 key 加密上面的 key-metadata（envelope） |
| properties | map<string,string> | 额外元数据 |
```

每个 snapshot 的 manifest list 元数据里也带 `key-id` 字段，标记本 snapshot 用哪个 key 加密 manifest list 的 key metadata [iceberg-spec-source]。**这是 envelope encryption**——表级 DEK（data encryption key）由外部 KMS 管理的 KEK（key encryption key）包裹。

**Key 替换（substitution）**：`key-id` 是字符串 ID，可以多 key 共存；rotate key 时新增一个 `key-id`、新 snapshot 用新 key、老 snapshot 保持老 key 引用即可。`encrypted-by-id` 实现 key 嵌套加密——支持"主 KEK 包中级 KEK 包 DEK"的多层结构。

#### 4.2 Parquet Modular Encryption——列级加密

表级 key 解决"manifest + data file 整体加密"，但要"列级"粒度（PII 列单独 key、其他列明文）需要 **Parquet Modular Encryption** [parquet-encryption-spec]。

Parquet 文件格式提供两种加密模式：

| 模式 | 覆盖范围 | 性能开销 |
|---|---|---|
| `EncryptionWithFooterKey` | 整文件用 footer key | 一把 key 简单 |
| `EncryptionWithColumnKey` | 指定列用 column key，footer 也加密 | 多 key 精细 |

模块化加密的"模块"对应 Parquet 内部 5 类元素 [parquet-encryption-spec]：

| 模块 | 加密 | 是否独立 AAD |
|---|---|---|
| Footer (0) | yes | yes |
| ColumnMetaData (1) | yes | yes |
| Data Page (2) | yes | yes |
| Dictionary Page (3) | yes | yes |
| Data Page Header (4) | yes | yes |

**Footer wrap** 是关键设计：footer 自身可以加密（`footer encryption`）或仅签名（`footer signing`），让"无 key 的 reader 也能读 footer 知道 schema，但不能读 data"。这保证了 Iceberg 引擎做 plan 时（只读 manifest + footer）不接触 PII key，scan 时才需要 column key。

**性能开销**[parquet-encryption-spec]：page 级加密，每 ~1MB 数据加 32 字节 overhead（nonce + tag + length），约 1/30000；AES GCM 在硬件加速下吞吐接近明文。

#### 4.3 ACL：Unity / Polaris 的 RBAC

Iceberg spec 不定义权限模型，权限由 Catalog 实现。两个主流方案：

**Unity Catalog（OSS + 商业）**[lakehouse-wiki__unity-catalog]：

```sql
-- 三层命名空间 + 分层 grant
GRANT USE CATALOG ON CATALOG prod TO data_team;
GRANT USE SCHEMA ON SCHEMA prod.sales TO analyst_team;
GRANT SELECT ON TABLE prod.sales.events TO role_analyst;

-- 列级动态视图（masking）
CREATE VIEW masked_events AS
SELECT
  event_id,
  CASE WHEN is_member('finance') THEN amount ELSE NULL END AS amount
FROM prod.sales.events;
```

商业版还支持 row-level filter、tag-based policy（ABAC）、column-level lineage。

**Apache Polaris（2026-02 TLP）**[lakehouse-wiki__polaris]：

```
Principal Role (identity role, 如 service_principal)
  ↓ assigned
Catalog Role (resource role, 如 table_reader)
  ↓ authorized to
Catalog / Namespace / Table privileges (SELECT / MODIFY / CREATE / ...)
```

Polaris 走"纯净 Iceberg REST + RBAC"路线——不做向量 / 模型 / Volume，但 RBAC 模型干净。**Credential Vending** 是 Polaris 的杀手锏：Catalog 不代理读，而是下发临时 STS token 给 client，让 client 直读 S3，避免 Catalog 成瓶颈。

## 陷阱与边界（约 450 字）

1. **维护任务并发跑会冲突**——`rewrite_data_files` 和 `expire_snapshots` 同时跑，前者 commit 时发现 snapshot 列表变了，retry 风暴。**串行化**维护任务，或用 Airflow/Prefect 的 external_sensor 互斥。

2. **z-order 不是银弹**——`SELECT count(*) FROM events WHERE user_id = X`（单列高基数过滤）走 z-order 反而比线性 sort 差；z-order 编码本身有 overhead，列数 3-5 列最佳，超过 5 列 ROI 递减。

3. **catalog retry ≠ engine retry**——Polaris/UC 的 OAuth 失败重试与 Iceberg `commit.retry.num-retries` 是两层。前者管"网络/CAS 通信层"，后者管"逻辑 commit 冲突"。调优时分别看。

4. **`remove_orphan_files` + S3 表路径变化**——S3 路径字符串大小写敏感、`s3://` vs `s3a://` 不一致都会让"看起来 orphan 实际不是"被误删。`--dry-run` 是必须的，先 `SELECT * FROM <table>.files` 比 `remove_orphan_files` 的输出长。

5. **partition evolution 后老数据查询慢**——partition spec 改了，老 partition 数据没重写，按新 spec 的查询对老分区只能退化成全扫。务必跟上一次 `rewrite_data_files`。

6. **加密 ≠ RBAC**——v3 encryption keys 防"存储介质外泄"（磁盘被偷、备份泄露），不替代 RBAC。有人有 `SELECT` 权限就能用 key 解密读全文。PII 场景必须 column key + RBAC 双层。

7. **format-version=3 提前用**——v3 spec 2025-06 才正式 ratify，1.10.0 是首个稳定版本 [lakehouse-wiki__iceberg]。1.8/1.9 实现的是 draft，spec 还有变化。生产用 v3 务必到 1.10.0+，并确认所有读端引擎都升级。

8. **Catalog 单点**——Polaris/UC 自身 HA 没做好的话，整个数据湖不可读。Catalog 至少 3 副本 + 跨 AZ；metadata 用 Postgres 时做 PITR 备份。

## 参考文献

本地来源（路径相对于 `datalake_materials/`）：

- `docs/iceberg/apache-iceberg__maintenance.html` — Recommended Maintenance 全文（expire_snapshots / remove_orphan_files / rewrite_data_files / rewrite_manifests）[iceberg-maintenance-docs]
- `docs/iceberg/apache-iceberg__performance.html` — Scan planning、metadata filtering、data filtering 机制 [iceberg-performance-docs]
- `docs/iceberg/apache-iceberg__reliability.html` — OCC、commit retry、serializable isolation 设计 [iceberg-reliability-docs]
- `specs/iceberg/apache-iceberg__spec-source.md` — §Optimistic Concurrency / §Encryption Keys / §Commit Conflict Resolution and Retry / §sort-orders [iceberg-spec-source]
- `specs/iceberg/apache-iceberg__configuration.html` — 全部表属性（write.target-file-size-bytes / commit.retry.* / history.expire.* / read.split.*）[iceberg-configuration-spec]
- `specs/parquet/apache-parquet__encryption.md` — Modular Encryption、Column Key、Footer Wrap、AAD 模块表 [parquet-encryption-spec]
- `docs/iceberg/apache-iceberg__partitioning.html` — Hidden partitioning、partition transform [iceberg-partitioning-docs]
- `wikis/lakehouse-wiki__iceberg.md` — Iceberg 综述（含 v3 八大特性、Netflix 数据点、维护命令 SQL）[lakehouse-wiki__iceberg]
- `wikis/lakehouse-wiki__unity-catalog.md` — UC OSS vs 商业、grant/revoke、动态视图 masking [lakehouse-wiki__unity-catalog]
- `wikis/lakehouse-wiki__polaris.md` — Polaris 三层 RBAC、Credential Vending、与 UC 对比 [lakehouse-wiki__polaris]
- `blogs/dremio/dremio__z-ordering-iceberg.html` — Z-Order 与线性 sort 的对比、何时用何时不用 [dremio-z-ordering-blog]
- `blogs/aws/aws__s3-tables-launch.html` — S3 Tables 托管 Iceberg（内置 maintenance）[aws-s3-tables-blog]
