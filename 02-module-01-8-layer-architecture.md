# Module 1 · 数据湖生态全景：8 层架构模型

> 课程 Part I · 全景与动机
> 关联模块：M0（动机）→ M2（两条主线）→ M3（物理存储）

## 1.1 开篇 Why

资深架构师面对湖仓生态时最常见的痛点不是"不懂某个项目"，而是**无法把零散的项目放进一张统一坐标系**。Spark、Trino、Iceberg、Parquet、Puffin、Polaris、Lance、Milvus、Unity Catalog……三十多个名字同时在跑，每个都在解决某一层的问题，但厂商文档从来不画对方的层。结果就是：选型时被某个项目"听起来很全"的话术带偏，跨层契约出问题时找不到谁负责。

本模块建立一张 **8 层架构心智模型**：从最底层的物理存储，到最顶层的业务流，每一层有自己的边界、跨层契约、与可替换项。读完这一模块，**任何一个湖仓项目都应该能在 30 秒内定位到它属于哪一层、它的契约上下游是谁**。

## 1.2 主体 How

### 1.2.1 8 层架构总图

```mermaid
graph TB
  L8[L8 · 业务流<br/>CDC 入湖 / BI 报表 / RAG / ML 训练 / Time-travel]
  L7[L7 · AI/ML 负载<br/>Spark / Flink / Ray / PyTorch / Trino / DuckDB]
  L6[L6 · 计算与查询引擎<br/>批 / 流 / OLAP / 训练引擎]
  L5[L5 · Catalog 与治理<br/>Polaris / Nessie / Unity / Gravitino / Glue / HMS]
  L4[L4 · 索引与统计<br/>Puffin / Lance Index / Page Index / Bloom / Zone Map]
  L3[L3 · 表格式<br/>Iceberg / Delta / Hudi / Paimon / Lance]
  L2[L2 · 文件格式<br/>Parquet / ORC / Avro / Arrow / Lance File]
  L1[L1 · 物理存储<br/>S3 / OSS / GCS / Azure Blob / HDFS / NVMe]
  L8 --> L7 --> L6 --> L5
  L5 -.控制面.-> L3
  L6 -.数据面.-> L4
  L4 --> L3 --> L2 --> L1
```

### 1.2.2 自底向上的逐层职责

| 层 | 主要职责 | 关键协议 / 实现 | 与上下游的契约 |
|---|---|---|---|
| **L1 · 物理存储** | 持久化字节；保证可用性与基本一致性 | S3 / OSS / GCS / Azure Blob / HDFS / NVMe | 提供 "object key + 不可变字节 + listing" 三件套；可能提供 conditional PUT |
| **L2 · 文件格式** | 把行/列/向量编码为字节流；自带 schema 与统计 | Parquet / ORC / Avro / Arrow（内存）/ Lance File | 上层只需要"读 footer + 按列读 page" |
| **L3 · 表格式** | 把多个文件组织成"有版本、有 schema、有 partition 的表" | Iceberg / Delta / Hudi / Paimon / Lance Table | 提交语义（OCC + Snapshot 链）；schema 演化；partition 演化 |
| **L4 · 索引与统计** | 加速 scan planning；提供非主键检索路径 | Iceberg Puffin / Lance Index / Parquet Page Index / Bloom / Zone Map | 不改原数据；以"sidecar 文件 + 引用元数据"形式存在 |
| **L5 · Catalog 与治理** | 把"表名 → 当前 metadata 指针"做原子切换；统一权限 / 血缘 / 发现 | Polaris / Nessie / Unity / Gravitino / Glue / HMS / Iceberg REST | 对 L3 暴露 CAS commit API；对 L6 暴露 load_table API |
| **L6 · 计算与查询引擎** | 把 SQL / DataFrame / 向量检索编译成对 L2/L4 的物理 I/O 计划 | Spark / Flink / Trino / DuckDB / StarRocks / DataFusion / LanceDB | 通过 L5 拿到当前 Snapshot；通过 L2/L4 直接读字节 |
| **L7 · AI/ML 负载** | 训练 / 推理 / 检索 / 报表 等业务负载 | PyTorch / Ray / RAG 应用 / BI 工具 / ML 平台 | 通过 L6 引擎或直接调 L5 SDK |
| **L8 · 业务流** | 端到端工作流：CDC → 入湖 → 治理 → 训练 → 上线 | Airflow / Dagster / dbt / MLflow / 自研 | 编排 L6/L7 的多个 job 形成可重入流水线 |

### 1.2.3 三面分离 · 控制面 vs 数据面 vs 计算面

把 8 层重新归类为三面，是判断"谁该演进、谁可以稳态"的关键工具：

```mermaid
graph LR
  subgraph CP["控制面 (Control Plane)"]
    C5[L5 Catalog]
    C5g[治理 · 权限 · 血缘]
  end
  subgraph DP["数据面 (Data Plane)"]
    D1[L1 存储]
    D2[L2 文件格式]
    D3[L3 表格式]
    D4[L4 索引与统计]
  end
  subgraph EP["计算面 (Compute Plane)"]
    E6[L6 引擎]
    E7[L7 负载]
    E8[L8 业务流]
  end
  CP -->|load_table / commit CAS| EP
  EP -->|直接读字节| DP
  CP -.metadata pointer.-> DP
```

| 面 | 演进节奏 | 失败爆炸半径 | 选型关注点 |
|---|---|---|---|
| **控制面** | 慢（协议要稳） | 大（断 Catalog 全栈瘫痪） | 协议标准化、HA、多租户、审计 |
| **数据面** | 中（格式升级慢、但兼容性是底线） | 中（特定表读不出来） | 兼容性、压缩比、随机访问、向量化 |
| **计算面** | 快（引擎和负载常换） | 小（单个 job 失败） | 性能、生态、SDK 成熟度 |

**实践含义**：把不同面的项目放在一起对比是常见错误。比如"选 Iceberg 还是选 Spark"——前者是 L3 表格式（数据面），后者是 L6 引擎（计算面），它们不在同一维度。Spark 既能读 Iceberg 也能读 Delta；Iceberg 既可被 Spark 读也可被 Trino 读。**面内对候选做横比，面间只看契约**。

### 1.2.4 跨层契约 · 三条主线

8 层之间并非松散堆叠，**有三条显式契约把整栈绑住**：

#### 契约 1 · 元数据指针（L5 → L3）

Catalog 持有"表名 → 当前 metadata 文件指针"的原子映射。Iceberg REST Catalog 协议把这件事标准化为 CAS 语义 `[lakehouse-wiki__iceberg-rest-catalog §2]`：

```
1. 客户端 GET 当前 metadata v42
2. 客户端写新数据 + 新 metadata v43 到对象存储
3. 客户端 POST /v1/{ns}/tables/{t}  body.requirements: { base-snapshot-id: v42 }
4. 服务端 CAS：若仍是 v42 → 200 OK；否则 409 CommitFailedException
```

契约要点：
- **L5 不解释 metadata 内容**，只做指针原子切换；
- **L3 不感知 L5 实现**（HMS / Polaris / Nessie 都行），只要 L5 提供 CAS；
- **L6 引擎不直接 commit**，必须通过 L5。

#### 契约 2 · Schema 演化（L3 ↔ L2）

表格式层管理 schema，但实际字节由文件格式层写。两者通过 **column id**（而非 column name）解耦：

| 操作 | 表格式层做什么 | 文件格式层做什么 |
|---|---|---|
| 加列 | metadata 加新 field id | 老文件没有该列 → 读为 null |
| 删列 | metadata 标记 tombstone | 老文件该列被忽略 |
| 改名 | metadata 改 name，id 不变 | 老文件按 id 仍能读到 |
| 加宽类型 | metadata 改 type | 老文件按旧 type 读，提升时按新 type 解读 |

Iceberg spec 明确："Schema evolution supports safe column add, drop, reorder and rename, including in nested structures" `[iceberg-spec-source.md §Goals]`。Lance 的 field id 也是同样设计——"Each field, including nested fields, have a unique integer id. At initial table creation time, fields are assigned ids in depth-first order" `[lancedb__format-table.html §Schema & Fields]`。

#### 契约 3 · 并发控制 / OCC（L3 ↔ L5）

并发写表靠乐观并发控制（OCC）。L3 假设冲突率低、先写后 CAS；L5 提供原子 CAS；冲突时 L3 重试或 abort。三件事必须协议化：

1. **冲突检测粒度**：表级 / 分区级 / 行级（v3 row lineage）；
2. **重试策略**：是 rebase 还是简单 retry；
3. **隔离级别**：serializable vs snapshot isolation。

Iceberg spec 给出明确定义 `[iceberg-spec-source.md §Optimistic Concurrency]`：

> "An atomic swap of one table metadata file for another provides the basis for serializable isolation. Readers use the snapshot that was current when they load the table metadata and are not affected by changes until they refresh."

Lance 表格式同样声明支持 "ACID transactions ... through Multi-Version Concurrency Control (MVCC)" `[lancedb__format-table.html §Overview]`。Delta / Hudi / Paimon 各自的并发协议虽然实现不同，但对 L5 的契约要求一致——**所有 commit 必须原子切换指针**。

### 1.2.5 用 8 层模型定位典型项目

| 项目 | L1 | L2 | L3 | L4 | L5 | L6 | L7 |
|---|---|---|---|---|---|---|---|
| **Apache Iceberg** | - | - | ✓ | - | REST spec | - | - |
| **Delta Lake** | - | - | ✓ | - | - | - | - |
| **Apache Hudi** | - | - | ✓ | - | - | - | - |
| **Apache Paimon** | - | - | ✓ | - | - | - | - |
| **Lance** | - | ✓ File | ✓ Table | ✓ Index | REST/Dir | - | - |
| **Parquet** | - | ✓ | - | Page Index / Bloom | - | - | - |
| **ORC** | - | ✓ | - | Stripe Index | - | - | - |
| **Puffin** | - | - | - | ✓ | - | - | - |
| **Apache Polaris** | - | - | - | - | ✓ | - | - |
| **Unity Catalog** | - | - | - | - | ✓ | - | - |
| **Apache Nessie** | - | - | - | - | ✓ | - | - |
| **AWS Glue** | - | - | - | - | ✓（自有 API） | - | - |
| **Spark / Flink / Trino** | - | - | - | - | - | ✓ | - |
| **DuckDB / DataFusion** | - | - | - | - | - | ✓ | - |
| **LanceDB** | - | - | - | - | - | ✓（嵌入式） | - |
| **Milvus / Qdrant** | ✓（自有存储） | - | ✓ | ✓ | - | ✓ | - |
| **PyTorch / Ray** | - | - | - | - | - | - | ✓ |

读这张表的方式：**每一行只标它"原生于"哪一层**。Spark 跨 L6 + L7 是因为它既是引擎又是 DataFrame API；Lance 跨 L2-L5 是因为它是"自底向上的栈式格式"——Lance 文件格式 → Lance 表格式 → Lance 索引 → Lance Catalog，原生一体化 `[lancedb__format-overview.html §Architecture Overview]`。

### 1.2.6 契约的演化压力

8 层架构看似稳定，实则每一层都在持续承压：

| 演化压力 | 主要冲击的层 | 当前形态 |
|---|---|---|
| 向量检索主流化 | L4 索引 / L3 表格式 | Puffin vector blob 提案 + Lance 一体化 + Iceberg v3 row lineage |
| 多模态数据 | L2 文件格式 | Parquet 不擅长变长张量；Lance v2 引入 Disk Pages 解决随机访问 `[lancedb__format-file.html §No Row Groups]` |
| 流批统一 | L3 表格式 / L6 引擎 | Paimon changelog + Flink 流写 + Spark 批读 |
| Catalog 多租户化 | L5 Catalog | REST Catalog + Vended Credentials + Scan Planning `[lakehouse-wiki__iceberg-rest-catalog §3]` |
| 跨云部署 | L1 物理存储 | 表 location 相对化（Iceberg v4 提案）`[iceberg-spec-source.md §File Locations in Metadata]` |
| 安全合规 | L2 文件格式 / L5 Catalog | Parquet Modular Encryption + Iceberg v3 表级密钥 `[apache-parquet__encryption.md]` `[lakehouse-wiki__iceberg §Section 3 Mechanism 11]` |

每一项压力都会同时影响多层——选型时不能只看一层。例如"向量检索主流化"要求 L3 支持 sidecar 索引文件、L4 提供向量 blob 协议、L6 引擎能消费这些 blob、L5 Catalog 能在 commit 时把 blob 与表关联——四层缺一不可。

## 1.3 陷阱与边界

**陷阱 1 · 用项目名当层名。** "我们用的是 Iceberg 栈"是常见说法，但 Iceberg 是 L3 表格式，Spark 是 L6 引擎，S3 是 L1 存储——它们都属于不同面，不能合并称为"Iceberg 栈"。表达架构时按层归类，不按项目归类。

**陷阱 2 · 跨层契约视为实现细节。** 实际上契约是协议核心。比如 Iceberg v3 引入 row lineage（first-row-id + last-updated-sequence-number）`[lakehouse-wiki__iceberg §Section 3 Mechanism 6]`——这是 L3 → L4 的契约变化，会让 L6 引擎的 scan planning 改路径。所有层都要协同升级，否则就是"spec 升了但引擎跟不上"。

**陷阱 3 · 把 Catalog 当数据库。** Catalog 的核心职责是 CAS 指针切换，不是元数据存储。把元数据塞进 Catalog 的关系表里去供 BI 查询是常见反模式——元数据 DB 单点 + commit QPS 上限就是天花板 `[lakehouse-wiki__iceberg-rest-catalog §7]`。

**陷阱 4 · 跨层 API 直接耦合。** 例如引擎直接读对象存储 listing 而不走 Catalog，看上去快但绕过了契约——commit 后新文件可能尚未 list 出来，造成读不到最新数据。Iceberg spec 明确要求"O(1) remote calls to plan the files for a scan and not O(n)" `[iceberg-spec-source.md §Goals]`，这是为了规避 listing。

**边界 · 8 层不是教条。** 实际部署中某些层会合并：LanceDB 同时是 L4+L6+L7；Milvus 是 L1+L3+L4+L6；Hive Metastore 是 L5 但带着 L3 部分语义。8 层是分析工具，不是部署蓝图。

## 1.4 参考文献列表

本地来源：
- `wikis/lakehouse-wiki__home.md`（全站 90+ 页导航，覆盖 L1-L8 各层项目清单）
- `wikis/INDEX.md`（24 页 lakehouse-wiki + 18 页 wikipedia 条目索引）
- `specs/INDEX.md`（Iceberg / Lance / Parquet / ORC / Arrow / Delta / Hudi / Paimon / Nessie / Polaris / Unity 等 spec 清单）
- `specs/iceberg/apache-iceberg__spec-source.md` §Goals, §Optimistic Concurrency, §File Locations in Metadata
- `specs/lance/lancedb__format-overview.html` §Architecture Overview, §File Format, §Table Format
- `specs/lance/lancedb__format-table.html` §Overview, §Schema & Fields
- `wikis/lakehouse-wiki__iceberg-rest-catalog.md` §2, §3, §5, §7
- `wikis/lakehouse-wiki__iceberg.md` §Section 3 Mechanism 6, Mechanism 11

外部参考：
- Apache Iceberg Project, *Iceberg Table Spec*, v3
- LanceDB Project, *Lance Lakehouse Format Specification*
