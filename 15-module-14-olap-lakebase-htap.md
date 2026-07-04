# Module 14 · OLAP 加速与事务扩展（Lakebase / HTAP）

> Part VI · 计算与查询引擎层 · 第二讲
> 上承 Module 13（批查询与流计算），下接 Module 15（ML 训练在湖上）

## 开篇 Why（约 350 字）

Module 13 讲的是"通用批 / 流引擎"——Spark、Trino、Flink、DuckDB 都是跨表格式、跨场景的通用查询引擎。但生产数据湖还有两类需求无法靠通用引擎满足：

1. **亚秒级 BI 查询**：业务方在 BI dashboard 上点一下，期望 1-2 秒返回；通用引擎扫 Parquet 的延迟受对象存储 round-trip 制约，再快也有个下界。这就需要专门的 OLAP 加速器（StarRocks / Doris / ClickHouse），它们通过本地缓存、向量化、列式偏执、MetaDB 把查询延迟压一个数量级。
2. **OLTP in Lakehouse**：湖表格式解决的是分析负载（OLAP），但 AI 数据湖越来越需要承载"在线事务"——比如向 RAG 应用提供实时状态、AI agent 的对话上下文、Feature Store 的在线特征读取。这些场景要求毫秒级单行读写、ACID 事务，是 Iceberg / Paimon / Lance 这类湖表格式无法承担的。这就是 Lakebase（Databricks 2026 GA）和更广义的 HTAP 在湖仓中的位置。

本讲先拆解三种 OLAP 加速策略（缓存、向量化、MetaDB），再拆解 Lakebase 在湖上做事务扩展的设计与代价，最后用 HTAP 的演进视角回答"何时需要、何时不需要"。

## 主体 How

### 一、OLAP 加速的三种策略

数据湖上的 OLAP 加速器（StarRocks / Doris / ClickHouse）不是替代 Spark / Trino，而是在它们和对象存储之间插入一层"加速层"。这层的核心策略有三类：

| 策略 | 核心机制 | 代表系统 | 加速效果 | 代价 |
|---|---|---|---|---|
| **数据缓存 + locality** | 把远程 Parquet 的 row group 缓存到本地 SSD/内存，按 metadata 做裁剪 | StarRocks、Doris | 命中后接近本地查询 | 缓存一致性、容量管理 |
| **向量化执行 + 列式偏执** | 全栈向量化、SIMD、Codegen、列式存储引擎 | ClickHouse、StarRocks | CPU 利用率提升 5-10× | 与开放格式耦合弱、生态封闭 |
| **MetaDB / 物化视图** | 把湖表预计算或部分元数据化到本地存储引擎 | Doris 物化视图、StarRocks 异步物化视图 | 重复查询秒级响应 | 物化视图刷新成本、数据一致性窗口 |

#### 1.1 StarRocks：数据缓存 + 与 Iceberg 集成

StarRocks 自我定位是"next-gen, high-performance analytical data warehouse"——MPP 架构、全向量化执行引擎、列式存储引擎、CBO 优化器、智能物化视图 `[starrocks__intro]`。它在湖上的角色由三件事定义：

- **Iceberg catalog（v2.4 起）**：作为 external catalog 接入，支持 Hive metastore / AWS Glue / Tabular 作为 metastore，HDFS / S3 / Azure Blob / GCS 作为存储 `[starrocks__iceberg-catalog]`。
- **数据缓存**：FE（Frontend）和 BE（Backend）/ CN（Compute Node）层缓存 Iceberg 的 metadata 与 data file，热数据重复查询接近本地性能。
- **统计信息收集（v3.4 起）**：可直接读 Iceberg metadata 获取表统计，无需主动触发统计收集 `[starrocks__iceberg-catalog]`。

StarRocks 的取舍：它是 OLAP 加速器，不是 ETL 引擎。湖上回填、合并、大规模 join 还是 Spark 的事；StarRocks 负责"把同一份 Iceberg 查得快"。它的 MySQL 协议兼容性让 BI 工具几乎零成本接入。

#### 1.2 Doris：MetaDB + 物化视图

Apache Doris 自我定位是"analytical data warehouse"，提供"lakehouse solution"——可扩展 connector 框架、存算分离架构、MPP + Pipeline 执行模型、向量化算子 `[apache-doris__lakehouse-overview]`。它在湖上的角色由三件事定义：

- **多 Catalog 联邦**：Hive / Iceberg / Hudi / Paimon / JDBC 都可创建为 catalog，SQL 可跨源 join `[apache-doris__lakehouse-overview]`。
- **数据缓存与 IO 优化**：内存 + 本地 SSD 多级缓存，针对对象存储的"高吞吐、低 IOPS、高延迟"做了定向优化 `[apache-doris__lakehouse-overview]`。
- **物化视图透明加速**：基于 SPJG（SELECT-PROJECT-JOIN-GROUP-BY）模式自动透明重写查询到合适的物化视图；支持全量、分区增量、定时、数据驱动四种刷新策略 `[apache-doris__lakehouse-overview]`。

Doris 在 Iceberg catalog 中支持读 snapshot、time travel、branch / tag 读、写入（INSERT / INSERT OVERWRITE / UPDATE / DELETE / MERGE INTO）`[apache-doris__iceberg-catalog]`。其官方 benchmark 自称在 1TB TPCDS（Iceberg）上整体执行时间是 Trino 的 1/3，平均查询延迟比 Presto 低 20%、p95 低 50% `[apache-doris__lakehouse-overview]`。

Doris 与 StarRocks 同源（都源自 Apache Doris 早期版本），分流后 StarRocks 偏重物化视图和 CBO，Doris 偏重存算分离和 connector 生态。两者在湖上的策略高度相似——都是缓存 + 向量化 + 物化加速。

#### 1.3 ClickHouse：列式偏执、向量化、MergeTree

ClickHouse 由 Yandex 开源，VLDB 2024 论文标题就是 "Lightning Fast Analytics"——其设计哲学是"列式偏执"：从存储到执行全栈列式，向量化 + SIMD + 运行时代码生成，MergeTree 系列引擎支持分区 + primary key index + skip index `[clickhouse__lightning-fast-analytics-vldb-2024]`。

ClickHouse 在湖上的角色与前两者不同：

- **它不是天然湖引擎**：ClickHouse 的强项是它自己的 MergeTree 存储引擎，而不是直接查 Iceberg / Delta。它通过 `Iceberg` table function / `iceberg_s3` 引擎读湖表，但性能不如读本地 MergeTree。
- **取舍**：把湖数据导入 ClickHouse 的 MergeTree 才能发挥其性能；但这违背了"数据留在湖里"的湖仓哲学。实务中常见模式是"湖写 Iceberg，热点数据定期 sync 到 ClickHouse"——这其实是一种物化视图策略。

ClickHouse 的最佳场景：**对单表聚合查询要求亚秒级、且能容忍数据从湖导入本地存储的延迟**。它不是通用湖查询引擎，而是"高速路边的加速器"。

### 二、三种策略的对比与选型

下表把三种加速策略拆到工程维度上对比，方便选型时做权衡。

| 维度 | StarRocks / Doris（缓存+向量化）| ClickHouse（列式偏执）| Doris MV / StarRocks MV（物化）|
|---|---|---|---|
| 数据位置 | 湖上 + 本地缓存 | 主要在本地 MergeTree | 湖上原始 + 本地预计算 |
| 查询延迟 | 100ms-秒级 | 10ms-秒级（单表强）| 10ms-100ms（命中时）|
| 数据一致性 | 缓存失效窗口 | 取决于 sync 频率 | 取决于刷新策略 |
| 适合负载 | 多表 join BI | 单表大聚合、时序 | 重复性高的 dashboard |
| 运维复杂度 | 中（MPP 集群）| 中-高（MergeTree compaction）| 中（MV 刷新调度）|
| 与开放格式耦合 | 强（原生 Iceberg）| 弱（需导入）| 强 |

选型经验：

- **BI dashboard 多表 join、查询模式多样、要求与湖表一致** → StarRocks 或 Doris（直接查 Iceberg）。
- **单表大聚合、时序日志、对亚秒级有强诉求** → ClickHouse（接受数据导入本地的代价）。
- **重复查询占比高、可容忍分钟级数据延迟** → 物化视图策略（Doris MV / StarRocks MV）作为前两者的补充。

### 三、Lakebase：湖上事务扩展

OLAP 加速器解决的是"分析查询更快"。但 AI 数据湖越来越需要"事务"——单行毫秒级读写、ACID、强一致。这是湖表格式（Iceberg / Paimon / Lance）的盲区，因为它们的设计目标是"批量 append + 偶尔 update"，不是 OLTP。

#### 3.1 Lakebase 的定位与三层架构

Databricks 在 2026 年 GA 的 Lakebase，自我定位是"new category of operational databases"——"a new, open architecture that combines the best elements of transactional databases with the flexibility and economics of the data lake" `[databricks__what-is-a-lakebase]`。其文档更直接：Lakebase 是"fully managed Postgres OLTP database engine integrated into the Databricks platform" `[databricks__lakebase-sync]`。

Lakebase 的底层架构源自 Databricks 2025 年收购的 Neon（公告见 `[neon__neon-and-databricks]`）。2026-06-30 Reynold Xin 的工程博客《From Monolith to Lakebase to LTAP》系统披露了内部架构——把单机 Postgres 拆成三层服务 `[databricks__lakebase-ltap-rethinking-database-storage]`：

```
┌─────────────────────────────────────────────────────────┐
│         Lakebase Compute（无状态 Postgres 引擎）        │
│  · 真正的 Postgres：wire protocol / SQL / 扩展 / 驱动    │
│  · stateless——可启停、可水平复制（read replicas）        │
│  · Scale-to-zero · Sub-second 冷启动                     │
└──────────────┬───────────────────────┬──────────────────┘
               │ (WAL writes)          │ (page reads)
               ▼                       ▼
   ┌──────────────────────┐  ┌──────────────────────────────┐
   │   SafeKeeper 层       │  │   PageServer 层               │
   │   外置 WAL 服务        │  │   外置数据文件服务             │
   │   · Paxos quorum 复制 │  │   · 接收 WAL → 物化 page       │
   │   · commit 即跨节点  │  │   · 行式 → 列式(Parquet) 转码  │
   │     持久化            │  │   · 多层缓存(buffer → local   │
   │   · 每 branch 独立LSN │  │     disk → PageServer)        │
   └──────────┬───────────┘  └────────────┬──────────────────┘
              │                            │
              └────────────┬───────────────┘
                           ▼
   ┌─────────────────────────────────────────────────────────┐
   │   对象存储（the lake）—— 单一 governed 副本             │
   │   · 开放列式格式（Parquet / Delta / Iceberg）           │
   │   · Postgres heap page 降级为缓存（可从列式文件重建）   │
   │   · 中间 row version 保留供 MVCC/PITR/branching，       │
   │     对 OLAP 读者隐藏；旧版本 GC 回收                    │
   └─────────────────────────────────────────────────────────┘
                           ▲
                           │ (read-only, open columnar)
   ┌────────────────────────┴────────────────────────────────┐
   │   Lakehouse 计算层：Spark / Databricks SQL / AI/BI /     │
   │   Model Serving——直接读开放列式格式，看到 snapshot-     │
   │   consistent 表                                          │
   └─────────────────────────────────────────────────────────┘
```

三层职责拆分（依据 `[databricks__lakebase-ltap-rethinking-database-storage]`）：

- **Lakebase Compute（计算层）**：真正的 Postgres 引擎，但**无状态**——"the compute layer becomes a stateless Postgres engine that can be started, stopped, and replicated freely, because it no longer owns the data"。这是 scale-to-zero、sub-second 冷启动、读副本水平扩展的前提。
- **SafeKeeper（WAL 层）**：commit 不靠本地磁盘 flush，而是"replicating the log record across a quorum of SafeKeeper nodes using Paxos-based network replication"。一次 commit 即跨节点持久化，单机磁盘故障不丢数据。博客专门论证这**不增加额外延迟**——任何严肃生产 Postgres 本来就需要同步网络复制（standby + sync replication），把 WAL 外移只是把"已经必要的网络跳"集中到专用服务。SafeKeeper/PageServer 组合可达成"5X higher write throughput and 2X lower read latency"。
- **PageServer（数据文件层）**：异步消费 WAL，把变更物化成 page，"materializing pages into low-cost cloud object storage (the lake)"。它是对象存储的 write-through cache——缓存未命中时从对象存储拉取 base page，再回放 WAL 重建最新状态。读路径有多层缓存兜底：buffer pool（本地内存）→ local disk cache → PageServer，"read latency is indistinguishable from a monolith"。

关键架构选择汇总：

- **Postgres 兼容**：真正的 PostgreSQL 引擎（不是 fork、不是兼容层），wire protocol / SQL / 驱动 / 扩展（pgvector、PostGIS）开箱即用 `[databricks__lakebase-sync]`。
- **存算分离（Neon 式三层）**：compute / SafeKeeper / PageServer 各自独立可扩展；compute 可暂停，存储保留。
- **共享对象存储 + 开放列式格式**：Lakebase 与 Lakehouse 共享底层对象存储，且 PageServer 物化时**把行式 Postgres 数据转码为列式 Parquet/Delta/Iceberg**——这就是 LTAP 范式的核心机制（详见 3.4）。
- **Unity Catalog 集成**：Lakebase 可注册为 Unity Catalog 中的一个 catalog，提供联邦查询；通过 synced tables 把 Lakehouse 数据 serve 到 Lakebase 供 OLTP 应用访问 `[databricks__lakebase-sync]`。
- **Branching / instant restore / point-in-time**：基于 storage-level versioning，"a branch or a clone is a metadata operation rather than a physical copy"——无论数据库多大都是毫秒级。PITR 不是独立的备份恢复流程，而是在某个 LSN 上开一个 branch，还支持"validate restores in an isolated branch before applying to production" `[databricks__lakebase-sync]` `[databricks__lakebase-ltap-rethinking-database-storage]`。

#### 3.2 Lakebase 在湖仓中的位置

```
┌─────────────────────────────────────────────────────────┐
│              Lakehouse (Iceberg / Delta)                 │
│            批 / BI / ML / AI 负载                        │
└─────────────────────────┬───────────────────────────────┘
                           │  Lakehouse Sync / synced tables
                           ▼
┌─────────────────────────────────────────────────────────┐
│                Lakebase (Postgres OLTP)                  │
│   RAG state · AI agent context · Feature Store online    │
│   单行 ms 级读写 · ACID · Postgres 兼容                   │
└─────────────────────────┬───────────────────────────────┘
                           │  共享对象存储层
                           ▼
┌─────────────────────────────────────────────────────────┐
│         Databricks-managed storage (S3 / GCS / Azure)    │
└─────────────────────────────────────────────────────────┘
```

Lakebase 的价值在 AI 数据湖生态中特别突出——它填补了"湖仓擅长批量分析"与"AI 应用需要在线状态"之间的鸿沟：

- **RAG 应用**：对话历史、向量检索结果缓存、agent 状态可写入 Lakebase，毫秒级读写。
- **Feature Store online serving**：训练特征在湖上批写，Lakebase 通过 synced tables 把特征 serve 到在线推理路径。
- **AI agent 状态**：多轮对话上下文、tool 调用结果，需要 OLTP 级一致性，Lakebase 直接承担。

#### 3.3 Lakebase 的两种部署模式与代价

Lakebase 文档里其实存在两种部署模式，对应的限制和能力差别很大，混在一起读容易误判 `[databricks__lakebase-sync]`：

| 维度 | **Provisioned 模式** | **Autoscaling 模式**（推荐用于 AI 应用） |
|---|---|---|
| 计费 | 预留 compute | 按 compute 用量计费，支持 scale-to-zero |
| 逻辑大小上限 | 2 TB（截至 2026-05 文档）`[databricks__lakebase-sync]` | 同上（公开文档未明确放宽） |
| 单实例并发连接 | 1000 上限 | 同上；可挂读副本水平扩展 |
| 冷启动 | 常驻实例，无冷启动问题 | sub-second 级（stateless compute + 对象存储作 ground truth）`[databricks__lakebase-ltap-rethinking-database-storage]` |
| Branching / PITR | 受限 | instant branching、metadata-only clone、isolated restore validation 全开 |
| Scale-to-zero | 不支持 | 支持——空闲自动停机，与 AI agent 的 ephemeral 生命周期天然对齐 |
| 典型场景 | 稳定负载的在线事务型应用 | AI agent 状态、RAG context、开发/测试环境 |

Lakebase 不是"湖仓免费升级到 OLTP"。无论哪种模式，代价都要清楚：

1. **2 TB / 1000 连接是 Provisioned 模式的硬约束**——它不是用来装数据湖全量数据的，而是装"在线状态"的子集。Autoscaling 模式虽然弹性更强，但单库逻辑大小上限公开资料未明确放宽。
2. **Postgres 兼容性是子集**——不是所有 PG 扩展都能跑；迁移前要核对 pgvector、postgis、pg_partman 等扩展的支持状态 `[databricks__lakebase-sync]`。少数 Postgres 类型（NaN、±Infinity、超出 decimal 范围的 NUMERIC、exotic/extension 类型）在 LTAP 列式物化时无法无损映射到 Parquet，会被放进同一张表的结构化 overflow 字段 `[databricks__lakebase-ltap-rethinking-database-storage]`。
3. **绑定 Databricks 平台**——虽然底层 Postgres 开源，但 SafeKeeper/PageServer、branching、instant restore、Unity Catalog 集成都是 Databricks 平台能力，跨厂商迁移不是"换个 Postgres 实例"那么简单。
4. **PageServer 物化延迟未量化**——OLTP 写入到 Lakehouse 可见的延迟，官方只说"asynchronously applies"，没给 SLA 数字。比 CDC 链路短，但不是零。
5. **OLTP 与 OLAP 的资源隔离**——Lakebase compute 与 Lakehouse compute 物理分离，但**存储共享对象存储**，IO 带宽是潜在争抢点；PageServer 物化时使用"spare CPU in the PageServer layer"，不抢 OLTP compute，但对象存储本身的 IOPS 仍是共享资源 `[databricks__lakebase-ltap-rethinking-database-storage]`。
6. **冷启动读放大**——Autoscaling 模式 sub-second 拉起 compute 不等于"第一次查询也快"。冷实例的首次查询若命中大量未在 PageServer 缓存中的历史 page，需要从对象存储拉取并回放 WAL，P99 延迟需要按业务场景 benchmark 验证。

#### 3.4 LTAP：Lakebase 提出的新范式

Lakebase 在 2026 年的工程博客里明确提出 **LTAP（Lake Transactional/Analytical Processing）** 概念，作为对 HTAP 的"deliberate play on HTAP"——刻意的反命题 `[databricks__lakebase-ltap-rethinking-database-storage]`。

**核心区别**：

| 维度 | HTAP（传统） | LTAP（Lakebase 提出） |
|---|---|---|
| 统一层级 | **引擎层**统一——一个引擎同时跑 OLTP + OLAP | **存储层**统一——OLTP 和 OLAP 用各自专用引擎，共享同一份开放列式数据 |
| 数据格式 | 专有格式（行存 + 列存副本内嵌） | 开放列式格式（Parquet / Delta / Iceberg），对象存储上**单一 governed 副本** |
| 引擎封闭性 | 单一厂商、新引擎 | Postgres + Spark/Iceberg 引擎，各自保留完整生态 |
| 特性完整度 | 新引擎要多年才能补齐 SQL/优化器/外键等 | Postgres 和 Lakehouse 各自已是成熟引擎，特性不缺 |
| 性能隔离 | OLTP 与 OLAP 常共享硬件，互相争抢 | compute 物理分离，存储层共享 |
| 数据同步 | 引擎内部 Raft/Redo 同步（毫秒级） | PageServer 物化即同步（异步、秒级窗口），无独立 CDC 管道 |

**LTAP 的关键机制——为什么"同步"不需要 CDC**：

```
传统 CDC 模式                      LTAP 模式（Lakebase）
─────────────                      ────────────────
Postgres ──CDC pipeline──> 数仓    Postgres ──WAL──> SafeKeeper
                                   SafeKeeper ──WAL──> PageServer
                                   PageServer ──物化(行→列转码)──> 对象存储
                                   对象存储 <──直读── Lakehouse 引擎
                                   
两份数据副本 + 同步延迟             一份 governed 副本 + 物化延迟
权限分两套治理                      Unity Catalog 统一治理
```

关键引文："there is no replication. There is a single governed copy of the data in open formats" `[databricks__lakebase-ltap-rethinking-database-storage]`。所谓 "Delta Lake sync" **不是独立同步任务**，而是 PageServer 物化过程的副产物——同一份物理存储，OLTP 走 Postgres 接口看，OLAP 走 Iceberg/Delta 接口看。

**freshness 机制**：分析查询开始时先向 Postgres 询问当前 LSN（一次便宜的元数据调用），然后从对象存储读已物化的列式数据，再从 PageServer merge 最近的未物化变更，得到"as of that LSN"的一致性快照。Postgres 本身"除了返回 LSN 这一个数字外，不承担任何分析读流量"。

**与 CDC/Zero-ETL 的本质区别**：CDC（也叫 mirroring / zero-ETL）需要显式选择同步表、有同步延迟、需要维护管道；LTAP 中"a table that exists is, by construction, already in the lake and already queryable"——不存在"被同步的表"列表，因为没有同步这一步。

**为什么 LTAP 不走 HTAP 路线**——博客给出三条原因 `[databricks__lakebase-ltap-rethinking-database-storage]`：

1. **Incomplete feature set**：新引擎补齐 SQL/优化器/外键需要多年；一个引擎同时干 OLTP 和 OLAP，特性债务翻倍。
2. **No ecosystem**：Postgres 和 Spark 各自背后是几十年的驱动、扩展、工具、运维知识；新引擎从零开始。
3. **No performance isolation**：HTAP 系统常把两类负载放同一硬件，"an analytical query starving the transactional workload"。

这三条共同根源是"在引擎层统一"。LTAP 反其道：**存储层统一，引擎各司其职**。

**对架构师的提示**：LTAP 的"同一份数据"是**物理层**的同一对象存储，不是**逻辑层**的同一份 row。OLTP 写入 Lakebase 后，Lakehouse 看到的是物化后的列式版本，存在秒级延迟窗口。这与 TiDB TiFlash（Raft 同步、毫秒级可见）的延迟特性根本不同——把传统 HTAP 的"实时分析"承诺搬到湖上 LTAP，是常见预期错位。



HTAP（Hybrid Transactional/Analytical Processing）是 Gartner 2014 年提出的概念，定义为"breaks the wall between transaction processing and analytics" `[wikipedia__htap]`。其核心承诺是同一份数据既能 OLTP 也能 OLAP，避免 ETL 在两个系统间搬运。

HTAP 的工程实现有两条路径，对应不同的存储/计算架构：

| 路径 | 代表系统 | OLTP 与 OLAP 关系 | 关键论文 |
|---|---|---|---|
| **行存 + 列存副本** | TiDB（TiKV + TiFlash）、SQL Server Socrates | OLTP 行存，OLAP 列存副本通过 Raft/Redo 同步 | `[pingcap__tidb-raft-htap-vldb-2020]` `[microsoft__socrates-sql-server-cloud-sigmod-2019]` |
| **共享存储 + 专用计算节点** | Aurora（OLTP）+ Aurora Serverless、PolarDB IMCI | OLTP 走共享存储卷，OLAP 在共享存储上做只读计算 | `[aws__aurora-design-considerations-sigmod-2017]` `[aws__aurora-avoiding-distributed-consensus-sigmod-2018]` `[alibaba__polardb-imci-htap-vldb-2023]` |
| **湖上 OLTP + 湖上 OLAP** | Lakebase + Databricks Lakehouse | OLTP 在 Postgres-on-lake，OLAP 在 Iceberg-on-lake，共享对象存储 | `[databricks__lakebase-sync]` |

HTAP 在湖仓中何时需要、何时不需要？

**何时需要**：

- AI 应用要在线状态（RAG agent context、对话上下文）。
- Feature Store online serving 要毫秒级读。
- 业务既要 BI 分析又要在线事务，且数据高度重合。
- 团队想避免 OLTP→OLAP 的 ETL 链路复杂度。

**何时不需要**：

- 纯分析场景、没有在线写入压力——直接用湖表格式 + OLAP 加速器即可。
- OLTP 数据量很小且与湖数据重合度低——单独跑 Postgres/MySQL 更简单，Lakebase 的代价不划算。
- 对 Postgres 兼容性要求严格、需要 PG 生态扩展——目前 Lakebase 是 Postgres 子集。
- 团队没有 Databricks 平台——Lakebase 是 Databricks 产品，不在其上就没有这个选项。

#### 4.1 HTAP 演进视角：从单机到湖上

把 HTAP 的演进放回时间轴，能看到一条清晰的趋势：

```
2014  Gartner 提出 HTAP 概念
      ↓
2017-2019  云原生 HTAP：Aurora / Socrates / PolarDB
           共享存储 + 行/列存副本，OLTP 仍是主，OLAP 附加
      ↓
2020  分布式 HTAP：TiDB（TiKV + TiFlash）
      Raft 同步行存到列存副本
      ↓
2023  云原生 HTAP 演进：PolarDB IMCI
      in-memory column index，重负载隔离
      ↓
2026  湖上 HTAP：Lakebase + Lakehouse
      OLTP 在 Postgres-on-lake，OLAP 在 Iceberg-on-lake
      共享对象存储作为统一底座
```

趋势的内核是"存储层不断下沉、计算层不断分裂"——从单机行存 + 列存副本，到云原生共享存储 + 专用计算，再到湖上对象存储 + 独立 OLTP/OLAP 引擎。每一步都让 OLTP 和 OLAP 的资源隔离更彻底，但代价是延迟窗口变长（行存到列存到湖表的同步不再是毫秒级）。

**架构师要明白**：湖上 HTAP 的"同一份数据"是物理层的"同一对象存储"，不是逻辑层的"同一份 row"。OLTP 写入到 Lakebase 后，要让 Lakehouse 看到这个数据，要么走 Lakehouse Sync（异步、有延迟），要么走 Unity Catalog 联邦查询（同步但慢）。这与 TiDB 的 TiFlash 列存副本（Raft 同步、毫秒级可见）在延迟特性上根本不同。

## 陷阱与边界（约 450 字）

1. **OLAP 加速器不是"装上就快"**。StarRocks / Doris 的缓存命中率决定性能下界。冷启动查询或缓存被淘汰后的首次查询，仍然要回对象存储取数据，延迟与 Trino 相当。架构师做 POC 时要测"缓存冷态"和"缓存热态"两组数据，不要被热态数据骗到。

2. **ClickHouse 与湖表格式的集成不是"原生"**。ClickHouse 直接查 Iceberg 的性能远不如查本地 MergeTree——把 ClickHouse 当通用湖查询引擎是错位。ClickHouse 的正确用法是"湖写 Iceberg + 热点数据 sync 到 ClickHouse MergeTree"，这其实是一种物化视图策略。

3. **物化视图的透明重写不是万能**。Doris / StarRocks 的 MV 透明重写基于 SPJG 模式 `[apache-doris__lakehouse-overview]`——超出这个模式（比如 window function、复杂 subquery）就不能重写。架构师设计数据管道时要把"哪些查询走 MV"作为设计约束，而不是寄望于优化器自动判断。

4. **Lakebase 的 2 TB 上限是软约束也是硬提示**。它说明 Lakebase 不是"把整个湖都装进来"，而是"把在线状态子集装进来"。如果业务希望 OLTP 全量数据都进 Lakebase，说明业务可能不适合湖上 HTAP，应该回到传统 RDBMS。

5. **湖上 HTAP 的延迟特性与传统 HTAP 不同**。TiDB 的 TiFlash 列存副本是 Raft 同步，毫秒级可见；Lakebase 到 Lakehouse 的同步是异步的，分钟级延迟。把传统 HTAP 的"实时分析"承诺搬到湖上 HTAP，是常见的预期错位。

6. **Postgres 兼容性是子集**。Lakebase 文档明确指出 Postgres 兼容性有限制 `[databricks__lakebase-sync]`。迁移前要核对所用 PG 扩展（pgvector、postgis、pg_partman 等）是否支持。

7. **OLAP 加速器与湖表格式的统计收集耦合**。StarRocks v3.4 起"可通过读 Iceberg metadata 获取统计而非主动触发" `[starrocks__iceberg-catalog]`——这意味着湖表的统计文件（Puffin / Statistics）质量直接影响加速器效果。如果 Iceberg 表没维护好统计，加速器也快不起来。

8. **缓存一致性是 OLAP 加速器的隐性运维成本**。湖表 append 后，StarRocks / Doris 的本地缓存如何感知？metadata cache 与 data cache 的失效策略不同；缓存淘汰策略（LRU vs LFU）对不同查询模式效果差异大。这些不是装上就好的——需要持续调优。

## 参考文献（约 180 字）

本地来源：

- `docs/starrocks/starrocks__intro.html` `[starrocks__intro]`、`docs/starrocks/starrocks__iceberg-catalog.html` `[starrocks__iceberg-catalog]` — StarRocks 定位与 Iceberg 集成
- `docs/doris/apache-doris__lakehouse-overview.html` `[apache-doris__lakehouse-overview]`、`docs/doris/apache-doris__iceberg-catalog.html` `[apache-doris__iceberg-catalog]` — Doris 湖仓方案与 Iceberg catalog
- `docs/lakebase/databricks__lakebase-sync.html` `[databricks__lakebase-sync]`、`docs/lakebase/databricks__lakebase-overview.html` — Lakebase Provisioned 与 Autoscaling
- `wikis/wikipedia__htap.html` `[wikipedia__htap]` — HTAP 概念与 Gartner 定义
- `blogs/databricks/databricks__what-is-a-lakebase.html` `[databricks__what-is-a-lakebase]` — Lakebase "新型操作数据库"定位
- `blogs/databricks/databricks__lakebase-ltap-rethinking-database-storage.md` `[databricks__lakebase-ltap-rethinking-database-storage]` — Reynold Xin 2026-06-30 工程博客，披露 Lakebase 三层架构（Compute / SafeKeeper / PageServer）、LTAP 范式、行→列转码、single governed copy 等核心架构细节
- `blogs/others/neon__neon-and-databricks.md` `[neon__neon-and-databricks]` — Neon 官方 2025-05-14 公告，确认 Databricks 收购 Neon，印证 Lakebase 底层架构来源
- `papers/query-engines/clickhouse__lightning-fast-analytics-vldb-2024.pdf` `[clickhouse__lightning-fast-analytics-vldb-2024]` — ClickHouse 设计与向量化
- `papers/lakebase/aws__aurora-design-considerations-sigmod-2017.pdf` `[aws__aurora-design-considerations-sigmod-2017]`、`papers/lakebase/aws__aurora-avoiding-distributed-consensus-sigmod-2018.pdf` `[aws__aurora-avoiding-distributed-consensus-sigmod-2018]` — Aurora 共享存储设计
- `papers/lakebase/microsoft__socrates-sql-server-cloud-sigmod-2019.pdf` `[microsoft__socrates-sql-server-cloud-sigmod-2019]` — Socrates HTAP
- `papers/lakebase/alibaba__polardb-imci-htap-vldb-2023.pdf` `[alibaba__polardb-imci-htap-vldb-2023]`、`papers/lakebase/alibaba__polardb-serverless-sigmod-2021.pdf` — PolarDB IMCI
- `papers/lakebase/pingcap__tidb-raft-htap-vldb-2020.pdf` `[pingcap__tidb-raft-htap-vldb-2020]` — TiDB Raft-based HTAP
- `papers/lakebase/singlestore__cloud-native-transactions-analytics-sigmod-2022.pdf` — SingleStore 云原生 HTAP
- `papers/query-engines/databricks__photon-sigmod-2022.pdf` — Photon 向量化执行引擎（Databricks 加速参考）
- `papers/query-engines/snowflake__elastic-dw-sigmod-2016.pdf`、`papers/query-engines/snowflake__elastic-query-engine-disaggregated-nsdi-2020.pdf` — Snowflake 弹性查询引擎（云原生 OLAP 参考）
