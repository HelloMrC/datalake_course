# Module 5 · 湖表格式核心抽象

> Part III · 表格式层 · 第 1 模块
> 阅读前置：Module 4 列式文件格式族
> 下一篇：Module 6 Iceberg v3 深度剖析

## 开篇 Why（约 350 字）

湖表格式（lake table format）的存在不是为了"再造一个 Parquet"，而是为了回答一个 Parquet 无法回答的问题——**当一份数据被多引擎、多用户、长时间反复写入、读取、修改、回滚时，怎么保证每次读到的都是一个一致、可追溯、可演化的快照？**

Parquet / ORC / Avro 是"文件格式"，它们解决"一个文件内的列存压缩与谓词下推"；湖表格式是"表格式"，它解决"一组文件如何被作为一个表来事务化管理"。具体要回答四件事：

1. **隔离性**：读不取锁，写不部分可见，并发写不丢更新。
2. **演化性**：加列 / 删列 / 改名 / 重排 / 改分区不重写历史数据。
3. **可追溯**：任意历史时刻的表状态可重放（time travel）。
4. **可寻址**：扫描规划 O(1) 远程调用，不随分区 / 文件数线性增长 [iceberg-spec §Goals]。

本模块抽取所有湖表格式共有的核心抽象——Snapshot / Manifest / Manifest List 三层元数据、OCC + sequence number 继承、Schema / Partition Evolution、Branching——作为 Module 6（Iceberg v3）与 Module 7（Lance）的共享心智模型。后续模块的差异化只在"怎么实现"这四件事，不在"要不要做"这四件事。

## 主体 How

### 1. 三层元数据：Snapshot / Manifest / Manifest List

所有现代湖表格式（Iceberg / Delta / Paimon / Hudi 1.0 / Lance）都遵循一个共同的分层模式：用一个**不可变的元数据指针**指向一个**不可变的快照**，快照指向**一组不可变的清单**，清单指向**一组不可变的数据文件**。

```
                  ┌────────────────────────┐
Catalog Pointer ─→│ Table Metadata (JSON)  │  ← 唯一可变：atomic swap
                  └──────────┬─────────────┘
                             │
                             ▼
                  ┌────────────────────────┐
                  │      Snapshot(s)       │  ← 时间点视图，构成 DAG
                  └──────────┬─────────────┘
                             │
                             ▼
                  ┌────────────────────────┐
                  │    Manifest List       │  ← 清单的清单，含分区摘要
                  └──────────┬─────────────┘
                             │
              ┌──────────────┴──────────────┐
              ▼                             ▼
   ┌────────────────────┐        ┌────────────────────┐
   │  Data Manifest     │        │  Delete Manifest   │
   └──────────┬─────────┘        └──────────┬─────────┘
              │                             │
              ▼                             ▼
        Data Files                Delete Files / DVs
```

以 Iceberg 为例（来源：[iceberg-spec §Overview]）：

- **Table Metadata JSON**：表的全局状态，含 schema、partition spec、sort order、snapshots 列表、refs（branches/tags）、统计文件引用。每次 commit 重写一份新 JSON，由 catalog 做原子 swap。
- **Snapshot**：嵌在 metadata 里，记录 `manifest-list` 路径、`parent-snapshot-id`、`sequence-number`、`summary.operation`，是某个时间点的表内容视图。
- **Manifest List**：Avro 文件，列出本 snapshot 包含的所有 manifest，含每个 manifest 的分区范围摘要（`field_summary.lower_bound / upper_bound`），用于规划时裁剪整个 manifest。
- **Manifest**：Avro 文件，列出具体数据 / 删除文件，含每个文件的列级统计（lower_bounds / upper_bounds / value_counts / null_value_counts）。
- **Data File**：Parquet / Avro / ORC，实际存数据。

为什么是三层而不是两层或四层？这是 **O(1) 远程调用规划扫描**目标的直接产物 [iceberg-spec §Goals]：

- 两层（metadata → files）会让 metadata JSON 膨胀到 GB 级，每次 commit 重写代价不可承受。
- 四层（多一层索引）会引入额外间接，且 manifest list 的分区摘要已经足够做一级裁剪。
- 三层刚好让"哪些文件属于这个 snapshot"（manifest list）、"每个文件的具体统计"（manifest）、"文件本身"（data file）各居一层，每层都能独立缓存与裁剪。

Manifest 复用是另一关键设计：同一 manifest 可出现在多个 snapshot 中（慢变数据），新 snapshot 的 manifest list = 旧 manifests + 新 manifest，这使**fast append**（小批量写入）的代价与写入量成正比，而非与表大小成正比 [iceberg-spec §Snapshots]。

### 2. OCC + Sequence Number 继承

#### 2.1 乐观并发控制（OCC）

湖表上"原子提交"的实现方式是 **atomic swap of metadata pointer** [iceberg-spec §Optimistic Concurrency]：

1. Writer 读取当前 metadata 版本 V。
2. 乐观地基于 V 计算 V+1（写新数据文件、新 manifest、新 manifest list、新 metadata JSON）。
3. 请求 catalog 把指针从 V swap 到 V+1。
4. 如果 swap 成功，commit 完成；如果失败（V 已被别的 writer 改成 V'），rebase 到 V' 重试。

reader 加载 metadata 后用当时的 `current-snapshot-id`，不受后续 commit 影响——这是"读不取锁"的物质基础 [iceberg-spec §Optimistic Concurrency]。

不同 catalog 的 swap 实现不同 [iceberg-spec §File System Tables / §Metastore Tables]：

| Catalog 类型 | swap 机制 |
|---|---|
| HDFS（deprecated v4）| atomic rename `<uuid>.metadata.json` → `v<V+1>.metadata.json` |
| Hive Metastore / Glue | check-and-put：验证 base 仍是 V，才写入 V+1 |
| REST Catalog（Polaris / UC / Nessie）| HTTP POST + 409 Conflict 重试 |
| 对象存储直写 | S3 Conditional PUT（`If-Match` ETag）|

#### 2.2 Sequence Number 继承

OCC 的痛点是 retry 代价——如果每次 retry 都要重写所有 manifest，大表 commit 会非常昂贵。Sequence Number 继承机制解决了这个问题 [iceberg-spec §Sequence Numbers]：

> Inheriting the sequence number from manifest metadata allows writing a new manifest once and reusing it in commit retries. To change a sequence number for a retry, only the manifest list must be rewritten.

具体做法：

- 写新 manifest 时，`manifest_entry.sequence_number` 字段写 `null`。
- 写 manifest list 时，把"乐观分配的" sequence number 写进 manifest list 的 `manifest_file.sequence_number`。
- 读时，`manifest_entry.sequence_number` 为 null 则用 manifest list 里 manifest 的 sequence number 回填。
- 如果 commit retry，**只需重写 manifest list**（把新的 sequence number 写进去），manifest 本身不重写。

`sequence_number` 的语义是"数据 / 删除文件加入表时的逻辑顺序"，用于 delete 文件的应用规划——只有 data sequence number ≤ delete sequence number 的 delete 才能作用到 data file 上 [iceberg-spec §Scan Planning]。

#### 2.3 Snapshot 隔离级别

不同 commit 操作要求的验证条件不同 [iceberg-spec §Commit Conflict Resolution and Retry]：

| 操作 | retry 条件 |
|---|---|
| append | 无条件，可 always retry |
| replace（compaction / format change）| 验证待删除的文件仍在表中 |
| delete（按文件）| 验证特定文件仍在表中 |
| delete（按表达式）| 可 always retry |
| schema / partition spec 更新 | 验证 schema 在 base 与 current 间未变 |

### 3. Schema Evolution

Schema evolution 的核心问题是：**怎么在不重写历史数据文件的前提下，让 SQL 表的列集合可演化？**

答案是用**field-id 而非列名**寻址 [iceberg-spec §Schema Evolution / Column Projection]：

- 每个列分配一个全局唯一的整数 id，加列时分配新 id（不复用已删字段 id）。
- 数据文件按 field-id 写列；读时按 field-id 投影，列名变了的旧文件仍可读。
- 演化产生新 schema id，旧 schema 仍保留在 `schemas` 列表里供旧 manifest 反查。

支持的演化操作 [iceberg-spec §Schema Evolution]：

| 操作 | 是否重写数据 | 备注 |
|---|---|---|
| add column | 否 | 分配新 field-id |
| drop column | 否 | 从 current schema 移除，旧文件该列变成"幽灵" |
| rename column | 否 | 改名不改 id |
| reorder column | 否 | schema 顺序变，文件内顺序不变 |
| widen type（int→long, float→double, decimal 加宽）| 否 | 见下方类型提升表 |
| narrow type | 不允许 | — |
| struct 字段重组（拆 / 合）| 不允许 | `struct<a,b,c> ↔ struct<a, struct<b,c>>` 禁止 |

v3 类型提升规则 [iceberg-spec §Schema Evolution]：

| Primitive type | v1/v2 promotions | v3+ promotions |
|---|---|---|
| `int` | `long` | `long` |
| `float` | `double` | `double` |
| `decimal(P,S)` | `decimal(P',S)` if `P' > P` | 同左 |
| `date` | — | `timestamp`, `timestamp_ns`（不可到 timestamptz）|

#### 3.1 为什么不能"按列名"寻址——反例

Hive 时代 `ALTER TABLE RENAME COLUMN` 后，旧 Parquet 文件保留旧列名，新查询匹配新列名失败，造成"silently incorrect results" [lakehouse-wiki__iceberg §Problems with Hive partitioning / Schema evolution]。

按列名寻址还有"un-delete 列"风险：删列后又加同名列，旧数据的值会被新列误读 [iceberg-spec §Correctness]。

#### 3.2 v3 的 Default Values

v3 之前，加列后旧行读出 null；v3 引入 `initial-default` 与 `write-default` [iceberg-spec §Default values]：

- `initial-default`：加列时设，给"加列前写入的行"用，模拟 SQL default 行为而不重写数据。
- `write-default`：加列后写入时如未提供该字段值则用此默认。
- 必填列加列时，两个 default 都必须设非 null；否则 writer 必须 fail。

### 4. Partition Evolution

#### 4.1 Hidden Partitioning（隐藏分区）

Hive 的分区是"显式列"：表多一列 `event_date`，查询必须 `WHERE event_date = '2024-01-01'` 才能用分区裁剪；写错格式或用错源列（如把 `processing_time` 当 `event_time`）会**silently 产生错误结果** [apache-iceberg__partitioning]。

Iceberg 的隐藏分区用**变换函数**从源列派生分区值 [apache-iceberg__partitioning]：

```sql
-- 表只声明列，不声明分区列
CREATE TABLE events (event_id BIGINT, ts TIMESTAMP, level STRING)
-- 分区配置用 transform 表达
PARTITIONED BY (days(ts), level);
```

查询 `WHERE ts >= '2024-01-01'` 时，引擎自动把 `ts` 上的谓词转换为 `days(ts)` 上的分区谓词，用户无需知道物理分区布局。

支持的 transform [iceberg-spec §Partition Transforms]：

| Transform | 说明 |
|---|---|
| `identity` | 不变 |
| `bucket[N]` | Murmur3 x86 32-bit hash mod N |
| `truncate[W]` | 截断到宽度 W |
| `year` / `month` / `day` / `hour` | 时间粒度提取 |
| `void` | 总是 null（用于"软删除"分区字段）|

#### 4.2 分区演化

分区演化是 metadata 操作，不重写历史数据 [apache-iceberg__partitioning]：

- 旧文件保留在旧 manifest（旧 partition spec），新文件写新 manifest（新 spec）。
- manifest list 同时引用两类 manifest，扫描时按 manifest 的 `partition_spec_id` 反查 metadata 推导分区谓词。
- 旧分区与新分区"split planning"：每种布局用各自的分区谓词独立裁剪。

```sql
ALTER TABLE sales REPLACE PARTITION FIELD days(ts) WITH hours(ts);
```

关键不变量：partition field id 不能复用——演化时分配新 id，避免跨 spec 的字段类型冲突 [iceberg-spec §Partition Evolution]。

### 5. Branching 与 Tagging

Iceberg 的 `refs` map 实现 Git-like 数据工作流 [iceberg-spec §Snapshot References / §Snapshot Retention Policy]：

- `main` 分支必存在，指向 `current-snapshot-id`。
- 其他 branch / tag 可独立设置 `min-snapshots-to-keep` / `max-snapshot-age-ms` / `max-ref-age-ms`。
- branch 是可变引用（commit 时更新指向），tag 是不可变引用（指向固定 snapshot）。

典型工作流 [apache-iceberg__branching]：

| 场景 | 用法 |
|---|---|
| WAP（Write-Audit-Publish）| `write.wap.enabled=true`，写 audit-branch，验证后 `fast_forward main audit-branch` |
| 历史审计 | tag 每周 / 每月 / 每年 snapshot，设不同 max-ref-age-ms |
| 实验开发 | 临时 branch，7 天后自动过期 |
| 回滚 | `rollback_to_snapshot` 把 main 指针移回旧 snapshot |

注意 schema 跨分支共享——表只有一个 current schema，写 branch 时用当前 schema 验证；做 time travel 读时用 snapshot当时的 schema [apache-iceberg__branching]。

### 6. 对比表：四种格式的三层抽象实现

| 维度 | Iceberg | Delta | Paimon | Hudi 1.0 |
|---|---|---|---|---|
| 表元数据 | metadata.json（每次 commit 重写）| _delta_log/NNN.json + checkpoints | snapshot file（JSON，连续编号）| .hoodie timeline（LSM 树）|
| 快照清单 | manifest list（Avro）| 直接在 commit log 的 add/remove action | manifest list（Avro）| FileGroup + FileSlice 概念 |
| 数据清单 | manifest（Avro，按 spec 分）| 文件直接在 log 里 add/remove | manifest（Avro，data + index 分）| base file + log file（FileGroup）|
| 列级统计 | manifest 内嵌（lower/upper/value_counts）| Per-file stats 在 log，stats 文件可选 | SimpleStats 嵌入 manifest | metadata 表的 column_stats partition |
| 分区演化 | 隐藏分区 + 多 spec 共存 | Hive-style 分区（显式） | 隐藏分区 + 多 spec | Hive-style（部分隐藏）|
| branch/tag | 原生 refs（v2+）| 表版本号 + UniForm 无原生 branch | UniForm Iceberg 兼容读 | 无原生 branch（timeline 即 DAG）|

来源：[delta-io__protocol §File Types / §Actions]、[apache-paimon__spec-snapshot / §spec-manifest]、[apache-hudi__tech-specs-1point0 §Timeline / §Data Files]、[lakehouse-wiki__iceberg §Architecture]。

## 陷阱与边界（约 450 字）

1. **OCC 不是无冲突**。OCC 让 retry 代价低，但高频并发写同一表仍会冲突雪崩。常见症状：`commit.retry.num-retries` 跑满后抛 `CommitFailedException`。生产实践要靠**写隔离**——不同 writer 写不同 partition 或不同 branch，main 分支只做 merge [lakehouse-wiki__iceberg §Pitfalls]。

2. **隐藏分区不是免费**。`days(ts)` 的分区裁剪需要 `ts` 谓词，但 `WHERE lower(name) = 'foo'` 这类函数包裹的谓词无法下推到分区层。培训数据团队识别"哪些函数会破坏分区裁剪"是上线必做项 [apache-iceberg__partitioning]。

3. **Schema evolution 的"加列不重写"是有代价的**。加列后旧行该列读 null，如果 `initial-default` 没设，必填列加列会直接报错。drop column 后 metadata 仍保留 field-id（防止复用），但 manifest 里的统计 map 会膨胀，需要 `rewrite_data_files` 重写后才能瘦身。

4. **分支不是 Git 分支**。Iceberg branch 共享 schema / partition spec / sort order，不能在 branch 里独立演化 schema——`ALTER TABLE ADD COLUMN` 会让所有 branch 同时看到新列 [apache-iceberg__branching]。如果要做 schema A/B 测试，需要不同表而非不同 branch。

5. **Time travel 不是免费的**。每个 snapshot 持有的数据文件不能被 GC，`expire_snapshots` 是必做的维护动作；不跑会让 metadata.json 膨胀到几十 MB，每次加载表都慢 [lakehouse-wiki__iceberg §Pitfalls]。

6. **Hive-style 分区在 Iceberg 里仍是合法的但反模式**。`PARTITIONED BY (user_id)` 这种高基数分区会让 manifest 数量爆炸，即使 Iceberg 的 manifest list 摘要能裁剪，metadata 层仍会累积数十万 partition entry [lakehouse-wiki__iceberg §Pitfalls]。

7. **Delta / Hudi 的"分支"语义不同**。Delta 无原生 branch，靠 UniForm 转 Iceberg 才能读；Hudi 1.0 的 timeline 是 LSM DAG，可模拟 branch 但不是 metadata 一等公民。跨格式选型时别假设 branch 行为一致。

## 参考文献（约 180 字）

本地一级来源：

- [iceberg-spec](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__spec-source.md) §Goals / §Overview / §Optimistic Concurrency / §Sequence Numbers / §Schema Evolution / §Partition Transforms / §Partition Evolution / §Snapshot References / §Commit Conflict Resolution
- [puffin-spec](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__puffin-spec-source.md)
- [apache-iceberg__schema-evolution](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__schema-evolution.html)
- [apache-iceberg__partitioning](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__partitioning.html)
- [apache-iceberg__branching](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__branching.html)
- [lakehouse-wiki__iceberg](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__iceberg.md)
- [delta-io__protocol](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/delta/delta-io__protocol.md)
- [apache-hudi__tech-specs-1point0](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__tech-specs-1point0.html)
- [apache-paimon__spec-snapshot](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-snapshot.html)
- [apache-paimon__spec-manifest](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-manifest.html)
