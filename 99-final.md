---
title: AI 数据湖生态架构课程
subtitle: 从 Iceberg 到 Lance · 全景到细节
author: 课程编写组
date: 2026-07-02
version: v1.0
toc: true
---

<div style="page-break-after: always;"></div>

# 前言

本课程围绕 **Apache Iceberg** 与 **Lance** 两条主线，系统讲解 AI 数据湖生态的 8 层架构、表格式协议、索引与统计、Catalog 治理、计算引擎、AI/ML 负载与业务流。

**目标读者**：资深架构师。每模块约 3000-5000 字，含架构图、代码示例、对比表与陷阱分析。

**来源策略**：一级来源为本地 `specs/` 下官方 spec（Iceberg / Lance / Parquet / Puffin / REST Catalog OpenAPI / Delta / Hudi / Paimon / Nessie / Polaris / Unity Catalog）；二级来源为 `wikis/` 下 lakehouse-wiki（24 页）与 Wikipedia（18 页）；三级来源为 `papers/` 学术论文；四级来源为 `blogs/` 与 `talks/` 工业实践。所有论断尽量带来源标注，如 `[iceberg-spec §5.2]`、`[lakehouse-wiki__iceberg.md]`。

**体例约定**：
- v3 新特性显式标注 `[v3]`
- 协议规定用"必须 / 应当"，实现选择用"通常 / 可以"
- spec 之间矛盾或社区讨论未决时，明确指出
- 能一张图说清的不写三段话

<div style="page-break-after: always;"></div>

# 目录

| Part | Module | 标题 |
|---|---|---|
| I 全景与动机 | 0 | 为什么需要"AI 数据湖" |
| | 1 | 数据湖生态全景：8 层架构模型 |
| | 2 | 两条主线对比：Iceberg vs Lance |
| II 基础层 | 3 | 物理存储与对象存储语义 |
| | 4 | 列式文件格式族 |
| III 表格式核心 | 5 | 湖表格式核心抽象 |
| | 6 | Iceberg v3 深度剖析 |
| | 7 | Lance 深度剖析 |
| | 8 | 横向对比与选型决策 |
| IV 索引与统计 | 9 | Iceberg 索引与统计生态 |
| | 10 | Lance 索引族与独立向量 DB |
| V Catalog 与治理 | 11 | Catalog 全景与 Iceberg REST 协议 |
| | 12 | Lake + Vector 三范式融合 |
| VI 计算引擎 | 13 | 批查询与流计算引擎 |
| | 14 | OLAP 加速与事务扩展 |
| VII AI/ML 负载 | 15 | ML 训练在湖上 |
| | 16 | 向量检索与多模 RAG |
| | 17 | 五大业务流实战 |
| | 18 | Time-travel + Branch 工作流 |
| VIII 生产化 | 19 | 生产化要点 |
| | 20 | 选型决策框架与团队演进 |
| | 21 | 综合案例与未来展望 |

<div style="page-break-after: always;"></div>

# Module 0 · 为什么需要"AI 数据湖"

> 课程 Part I · 全景与动机
> 关联模块：M1（8 层架构）→ M2（Iceberg vs Lance）

## 0.1 开篇 Why

数据栈过去十五年的演进可以用一句话概括："**搬运数据**的成本，正在超过**存数据**本身的成本。"

数据仓库时代（DW）解决了"结构化分析"问题，但代价是 ETL 把数据从源系统搬到 MPP 仓里、再搬到分析层。数据湖（Data Lake）时代解决了"什么都能存"的问题，但 schema-on-read + 一堆文件又让"治理"几乎不存在——于是诞生了"数据沼泽"（data swamp）。Lakehouse 时代把表语义（ACID / Schema / Time Travel）补回到湖上的 Parquet/ORC 文件，让 BI 与 ML 共享一份"事实"。

但 2024 年之后，新一波摩擦来了：**RAG / 多模检索 / Embedding 训练**把"向量"变成了一等数据，向量又长在独立的 Vector DB（Milvus / Qdrant / pgvector）里。原本 BI 和 ML 已经为了"谁来读 Parquet"争论了十年，现在多出来一个"向量副本"，三套语义又一次割裂。本模块回答两个问题：

1. 四代数据栈各自解决了什么、留下了什么摩擦？
2. 为什么"让湖支持向量就地检索"是这一代架构的核心命题？

## 0.2 主体 How

### 0.2.1 四代演进 · 一张图说清

```mermaid
graph LR
  subgraph G1["第一代 · 数据仓库 (1980s-2010s)"]
    A1[Operational DB] -->|ETL| A2[DW MPP]
    A2 --> A3[BI Reports]
  end
  subgraph G2["第二代 · 数据湖 (2010-2018)"]
    B1[Any Source] -->|Dump| B2[HDFS / S3]
    B2 --> B3[Spark / Hive]
    B3 --> B4[BI + ML]
  end
  subgraph G3["第三代 · Lakehouse (2018-2024)"]
    C1[Lake + Table Format<br/>Iceberg/Delta/Hudi] --> C2[Open Parquet/ORC]
    C2 --> C3[BI + ML + Streaming]
  end
  subgraph G4["第四代 · AI Data Lakehouse (2024-)"]
    D1[Lake + Table + Vector Index] --> D2[Parquet + Lance + Puffin]
    D2 --> D3[BI + ML + RAG + Multimodal]
  end
  G1 --> G2 --> G3 --> G4
```

| 代次 | 解决了什么 | 留下的摩擦 |
|---|---|---|
| **DW（数据仓库）** | schema-on-write、ACID、维度建模、OLAP 高性能 | 非结构化数据进不来；ETL 链长；数据延迟大；专有格式锁定 `[lakehouse-cidr-2021 §1]` |
| **Data Lake（数据湖）** | 任意格式原始存储、低成本、schema-on-read | "数据沼泽"：无事务、无版本、无 schema 强约束 `[wikipedia__data-lake]` |
| **Lakehouse** | 在湖上叠"元数据层"补 ACID/版本/索引；BI 和 ML 共享 open Parquet | 向量 / 多模检索仍要二次搬运到独立 Vector DB `[lakehouse-cidr-2021 §3.2]` |
| **AI Data Lakehouse** | 向量就地化 + 多模原生 + 跨模 join | 协议仍在演化（Puffin vector blob、Lance v2、Iceberg v3）；选型争议未决 `[lakehouse-wiki__lake-plus-vector]` |

四代演进的共性："**每一代都在消除上一代的搬运**。"DW 把数据搬到统一仓里；Lakehouse 把表语义搬回湖上；AI Data Lakehouse 则试图把"向量索引"也变成湖的一等公民，而不是另起一份。

### 0.2.2 第一代到第三代 · 旧摩擦的拆解

**第一代 DW 的核心痛点**——Armbrust 等人在 2021 年 CIDR 论文里枚举得很清楚 `[lakehouse-cidr-2021 §1-§2]`：

- **数据陈旧（data staleness）**：staging area + 周期 ETL → 业务侧拿到的"今天数据"实际上是昨天甚至上周的；
- **可靠性差**：lake 和 warehouse 两套系统，SQL 方言、数据类型、schema 不一致，跨系统 ETL 出 bug 概率高；
- **TCO 高**：仓内副本 + 商业仓锁定 + 持续 ETL 算力成本；
- **ML/DS 不友好**：ML 框架（TensorFlow / PyTorch / Spark MLlib）无法高效走 ODBC/JDBC，需要从仓里再 export 一次。

**第二代 Data Lake 的失败模式**——维基百科条目和 Tudelft 综述都引用了 Cambridge Semantics CTO Sean Martin 的那段名言 `[wikipedia__data-lake]`：

> "We see customers creating big data graveyards, dumping everything into Hadoop distributed file system (HDFS) and hoping to do something with it down the road. But then they just lose track of what's there."

加上 Gartner 在 2014 年的批评：缺乏元数据治理的湖会变成沼泽（"data swamp"）`[tudelft__data-lakes-survey-tkde-2023 §2.2]`。Tudelft 综述进一步把"治理缺失"细化为四类：语义未知、数据质量未知、provenance 未知、安全/隐私 oversight 缺失。

**第三代 Lakehouse 的解法**——CIDR 2021 论文给出技术定义 `[lakehouse-cidr-2021 §1]`：

> "Lakehouse ... (i) open direct-access data formats, such as Apache Parquet and ORC, (ii) first-class support for machine learning and data science workloads, and (iii) state-of-the-art performance."

具体实现路径是"在湖上加一层元数据层"——Delta Lake / Iceberg / Hudi 这三家在 2016-2019 年间独立出现：

- Delta Lake（Databricks）：把"哪些文件属于当前表"写在湖里的 Parquet transaction log 上；
- Apache Iceberg（Netflix 起源）：用 metadata.json + Manifest List + Manifest 三层树管理"哪些文件属于某个 Snapshot"；
- Apache Hudi（Uber 起源）：专注流式入湖 + upsert。

这一层的共同价值——"事务、版本、零拷贝克隆、time travel"在湖上原生可用 `[lakehouse-cidr-2021 §3.2]`。论文也指出：experience shows they generally provide similar or better performance to raw Parquet/ORC data lakes, while adding highly useful management features。

### 0.2.3 第四代 · 新摩擦的浮现

Lakehouse 解决了"BI 和 ML 共享一份 Parquet"的问题，但 2023 年后 RAG / 多模 Embedding / 向量检索崛起，**新的搬运成本**又出现了：

**摩擦 1 · ETL 搬运（再演一次）**

原始文档（doc / image / audio）躺在湖里；Embedding 计算后写入独立 Milvus / Qdrant；RAG 应用读 Vector DB。从湖到向量库又是 ETL——且 Embedding 模型升级时，全量重算 + 重建索引成本巨大。

**摩擦 2 · 双写一致性风险**

业务流水同时写 Iceberg 事实表（结构化字段）和 Milvus（向量字段）。任一边写失败都会导致"事实表说该行存在 / 向量库找不到"或反之。Lakehouse 那一层好不容易补上的 ACID，在跨向量库时又破了。

**摩擦 3 · 跨模 join 困难**

RAG 典型查询："对用户的提问，先在向量库里检索 top-k 文档，再回到湖里 join 该文档的元数据（作者、权限、版本）"。两次系统往返 + 两套权限模型 + 两套版本协议，工程上非常脆弱 `[lakehouse-wiki__lake-plus-vector §Why Integration]`。

### 0.2.4 命题：让湖支持向量就地检索

Lakehouse Wiki 在 "Lake + Vector 融合架构" 一页给出了命题陈述 `[lakehouse-wiki__lake-plus-vector §Why Integration]`：

> "Don't move data — let the lake support vector retrieval in-place."（让湖支持向量就地检索）

这条命题的工程含义有四层：

1. **数据就地**：Embedding 列与原始列共存于同一张湖表的同一份数据文件中，不另起存储；
2. **索引就地**：向量索引（HNSW / IVF-PQ / DiskANN）作为湖表"一等公民"索引存在，不是外挂；
3. **版本就地**：索引随表的 Snapshot 演化，time-travel 一个旧 Snapshot 也能拿到那时的索引；
4. **权限就地**：向量列与结构化列共用同一套 ACL，不再两套治理。

命题一旦实现，前述三个摩擦就同时消解：

- ETL 搬运消失（向量与原始列同表）；
- 双写一致性消失（一次 commit 把数据 + 索引一起原子提交）；
- 跨模 join 自然变成 SQL（`SELECT ... FROM images i JOIN docs d ON vector_distance(...)`，由引擎下推）。

### 0.2.5 三条落地路径

Lakehouse Wiki 在同一页给出了三条已经工业落地或正在落地的路径 `[lakehouse-wiki__lake-plus-vector §Three Implementation Paradigms]`：

| 范式 | 一句话定义 | 代表实现 | 适配场景 |
|---|---|---|---|
| **A · 向量沉到湖表（Puffin）** | Iceberg 把 HNSW / IVF-PQ 索引作为 Puffin blob 文件附在表旁 | Iceberg + Puffin（社区提案中） | Iceberg 已部署 + 向量规模 ≤ 千万级 + QPS 不极端 |
| **B · 多模原生湖表格式（Lance）** | 从零开始设计"多模 + 向量 + 随机访问"原生格式 | Lance / LanceDB | 多模资产多 + 训练任务重 + 向量 1 亿+ |
| **C · 独立 Vector DB + 统一 Catalog** | 保留成熟 Milvus / Qdrant，但 Catalog 层把两边对齐 | Unity / Polaris / Gravitino + Milvus/Qdrant | 已运行 Milvus/Qdrant + 大规模 + 不愿改 |

三条路径并不互斥——大型团队常常 **A + C 共存**：高频小向量表用 Puffin，大规模多模向量仍走独立 Vector DB，治理层统一注册到 Unity/Polaris `[lakehouse-wiki__lake-plus-vector §Decision Framework]`。

一个更激进的"团队主张"（同页明示）：

> 短期稳态（L1-L2）：范式 C；长期目标（L2-L3）：范式 B（Lance 作为多模主向量）；过渡路径：C → B（治理先行，物理后融合）。

这个主张面向"BI + AI 共存 + 多模为主线"的中大团队；纯 BI 团队、纯 LLM 团队、纯经典 ML 团队不需要跟随。

### 0.2.6 一体化带来的新能力

如果"向量就地"命题真的实现，会解锁四类此前做不了的能力 `[lakehouse-wiki__lake-plus-vector §New Capabilities]`：

| 新能力 | 工程含义 | 旧架构为何做不到 |
|---|---|---|
| **跨模 join** | SQL `JOIN ... ON vector_distance(...)` 由引擎下推 | 跨系统，无法在 SQL 内表达 |
| **Time-travel RAG** | "用上周语料回答问题"做回归测试 | Vector DB 通常无版本，无法回到任意历史快照 |
| **单一权限模型** | Unity / Polaris 管一份 ACL，向量列也覆盖 | Iceberg 表 + Milvus collection 两套权限模型 |
| **流批统一 Embedding 刷新** | Paimon changelog → 新 Embedding → 自动重建索引 | 流批分离时只能 T+1 重建 |

## 0.3 陷阱与边界

**陷阱 1 · 过早一体化。** 向量规模小、场景简单时，独立 Vector DB + 批同步足够。强行把向量塞进 Puffin / Lance 会让运维复杂度先涨上来，收益滞后。**判据**：千万级以下向量 + QPS < 100，先维持 C 即可。

**陷阱 2 · Catalog 成为新瓶颈。** 一体化后所有访问都过 Catalog；commit throughput、HA、元数据 DB 单点都是新风险点。社区方案 REST Catalog 在 1k-5k QPS 区间是健康的 `[lakehouse-wiki__iceberg-rest-catalog §5]`，再高就要做分片 / 缓存。

**陷阱 3 · 版本协议漂移。** Lance v2 / Puffin vector blob / Iceberg v3 三套协议都在快速演化，升级路径需要密切跟踪。生产环境应优先 1.10.0+ 这类"spec 已定型"版本 `[lakehouse-wiki__iceberg §Section 3 Mechanism 6]`。

**陷阱 4 · 把"AI 数据湖"当作数据湖换皮。** 真正的命题是"消除搬运"，不是"在湖里再装一层 Vector DB"。如果加了向量层但 Embedding 重算仍要全量离线跑、ACL 仍要双份维护，那就是"假装一体化"。

**边界 · 不是所有团队都需要这一代。** 维基百科条目直白记录了 Lakehouse 的定义仍存在多义性 `[wikipedia__data-lakehouse]`："the term data lake is used with many different meanings"——AI Data Lakehouse 同样如此。纯事务型业务仓、纯经典 ML 平台、纯 RAG demo 都不必迁移。

## 0.4 参考文献列表

本地来源：
- `papers/lakehouse/databricks__lakehouse-cidr-2021.pdf` §1, §2, §3.2（pypdf 提取）
- `wikis/wikipedia__data-lakehouse.html`（重定向到 Data lake #Data lakehouses 段）
- `wikis/wikipedia__data-lake.html`（Data lake 定义、历史、批评段）
- `wikis/wikipedia__data-warehouse.html`（DW 定义、OLTP/OLAP 区分、维度建模）
- `papers/surveys/tudelft__data-lakes-survey-tkde-2023.pdf` §2.1-§2.2（数据湖概念演化与批评）
- `wikis/lakehouse-wiki__lake-plus-vector.md`（三范式、决策框架、新能力、陷阱）
- `wikis/lakehouse-wiki__iceberg.md` §Section 3 Mechanism 6（v3 spec 时间线）
- `wikis/lakehouse-wiki__iceberg-rest-catalog.md` §5（性能数字）

外部参考（仅作概念溯源，不展开）：
- Armbrust et al., *Lakehouse: A New Generation of Open Platforms*, CIDR 2021
- Hai, Koutras, Quix, Jarke, *Data Lakes: A Survey of Functions and Systems*, TKDE 2023

<div style="page-break-after: always;"></div>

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

<div style="page-break-after: always;"></div>

# Module 2 · 两条主线对比：Iceberg（BI/SQL）vs Lance（ML/Vector）

> 课程 Part I · 全景与动机
> 关联模块：M0（动机）→ M1（8 层架构）→ M5-M7（表格式核心）

## 2.1 开篇 Why

M1 把 8 层架构里"表格式层 L3"列为一层。但在 L3 内部，2024 年后明显分化出**两条设计哲学完全相反的主线**：

- **Iceberg（Apache，Netflix 起源）**——把 BI/SQL 语义补回湖上的"主流派"；
- **Lance（LanceDB，LanceDB Inc. 起源）**——为 ML/向量/多模从零设计"反派"。

社区把它们放在"对比表"里横评时常常流于参数比拼（"都支持 ACID、都支持 schema 演化"）。但真正决定选型的是它们的**第一性原理差异**：

> Iceberg 把"行号"视为派生量，元数据首要服务 scan planning；Lance 把"行号"视为一等公民，元数据首要服务随机访问与向量检索。

这一句话几乎可以解释后续所有差异：为什么 Iceberg 用 Parquet/ORC/Avro 作底层文件而 Lance 自造文件格式；为什么 Iceberg 的索引走 Puffin sidecar 而 Lance 的索引是表内一等对象；为什么 Iceberg v3 才引入 row lineage 而 Lance v1 就有 stable row id。本模块拆解这两条主线。

## 2.2 主体 How

### 2.2.1 设计哲学对比

| 维度 | Iceberg | Lance |
|---|---|---|
| **元数据首要服务对象** | scan planning（避免 list、加速分区剪裁） | 随机访问（点查、向量 follow-up read、训练采样） |
| **行号（row id）地位** | 派生量；v3 才引入 first-row-id | 一等公民；v1 起 stable row id |
| **底层文件格式** | 复用 Parquet/ORC/Avro | 自造 Lance File Format（v2 列存） |
| **索引地位** | 旁挂（Puffin sidecar 文件，社区提案中） | 表内一等对象（同生命周期管理） |
| **manifest 范式** | 三层树：metadata.json → Manifest List → Manifest → Data File | 两维：fragment × data file（每 fragment 多列文件） |
| **commit 范式** | OCC + CAS（Catalog 持指针） | MVCC + commit 直接到对象存储或外部 manifest store |
| **演化策略** | 兼容为王：v1 → v2 → v3 → v4（v3 落地、v4 进行中） | 栈式 spec：File / Table / Index / Catalog 各自独立演化 |
| **目标工作负载** | BI / SQL / 流式入湖 / 通用分析 | ML 训练 / 向量检索 / 多模 RAG |

哲学差异的物理后果用一段引文说清——Lance format overview 直白陈述 `[lancedb__format-overview.html §File Format]`：

> "The Lance file format is optimized for cloud object storage and highly selective reads. It avoids Parquet-style row groups, uses structural encodings that support efficient random access, and keeps statistics and search structures out of the file format."

注意三个关键词："**avoids Parquet-style row groups**"（不要 row group）、"**random access**"（随机访问优先）、"**statistics and search structures out of the file format**"（索引独立于文件）——这三条直接针对 Parquet + Iceberg 路线的反向选择。

### 2.2.2 行号 · 一等公民 vs 派生量

这是两条主线最根本的分水岭。

#### Iceberg 的行号观

Iceberg v1 / v2 不存在"行号"概念。Manifest 只记录"文件路径 + 文件级统计（min/max/null_count）"。要定位某一行，需要：

1. 找到包含它的 data file；
2. 在文件内 scan 到目标行。

v3 引入了 Row Lineage——manifest 增加 `first-row-id` 和 `last-updated-sequence-number` 字段 `[lakehouse-wiki__iceberg §Section 3 Mechanism 6]` `[iceberg-spec-source.md §Version 3]`。但 row id 仍然是"派生量"——它由 manifest + 文件内位置推导，不是文件内显式存储。这有一个工程后果：

- 行级 delete 需要单独的 delete file（position delete 或 equality delete）；
- v3 的 Binary Deletion Vector 也是 Puffin blob 形式 `[lakehouse-wiki__iceberg §Section 3 Mechanism 5]`；
- 跨 Snapshot 追溯一行需要 manifest 链 + 文件内 scan。

这套设计对 BI / scan 工作负载完全够用——BI 不在意单行定位成本，在意整体 scan throughput。

#### Lance 的行号观

Lance v1 起 stable row id 就是一等公民 `[lancedb__format-table.html §Row Lineage]`：

> "Row address, Stable row ID, row version tracking, and change data feed. See Row ID & Lineage Specification."

加之一等索引（向量索引通过 row id 反查原始数据），Lance 的典型查询路径是：

1. 向量索引返回 top-k row id；
2. 用 row id 做随机读，每个 row 对应一个 page 内偏移；
3. 一次 I/O 拿到原始数据。

Lance File Format 在 spec 里专门解释为什么"没有 row group" `[lancedb__format-file.html §No Row Groups]`：

> "Unlike similar formats, there is no 'row group' concept, only pages. We believe the concept of row groups to be fundamentally harmful to performance. If the row group size is too small then columns will be split into 'runt pages' which yield poor read performance on cloud storage. If the row group size is too large then a file writer will need a large amount of RAM ... Instead, to split a file amongst multiple readers we rely on the fact that partial page reads are possible."

也就是说，Lance 认为行号 + 大 page（默认 8MB）+ 部分页读 = 既能随机访问又能并行 scan，不需要 row group 这个中间层。

### 2.2.3 索引 · 旁挂 vs 一等对象

| 维度 | Iceberg + Puffin | Lance Index |
|---|---|---|
| 物理形态 | 独立 Puffin sidecar 文件 | 表内一等对象 |
| 协议状态 | 容器格式稳定；vector / HNSW blob 类型社区提案中 | 标量 / 向量 / 全文 / 系统索引四族已稳定 |
| 当前 blob 类型 | `apache-datasketches-theta-v1`、`deletion-vector-v1` 仅 2 种 | IVF-PQ / HNSW / DiskANN / Scalar BTree / Bitmap / FTS 等 |
| 与表的耦合 | 通过 manifest 引用；索引和数据可独立演化 | 索引由 table metadata 描述；事务统一管理 |
| 演化路径 | v3 后才会有完整 vector blob 标准 | v1 即原生病态支持 |

Iceberg 的 Puffin 路径是"先有事实表，再挂索引"——适合 BI 场景里"主流是 scan，索引是辅助"。Lance 的路径是"表和索引一起设计"——适合 ML 场景里"向量检索是主路径，scan 是辅助"。

Iceberg spec 对 Puffin 的官方 blob 类型非常克制 `[lakehouse-wiki__iceberg §Section 3 Mechanism 5]`：

> "Bloom Filter / HNSW / bitmap indexes are community proposals not yet accepted by Puffin spec. The complete realization of 'running vectors on the lake' still requires blob type standardization or the Lance path."

Lance spec 反过来直接陈述 `[lancedb__format-overview.html §Index Formats]`：

> "Indices are first-class table objects. Lance tables define how indices are discovered, versioned, and coordinated transactionally, while the index formats themselves remain decoupled from both the file encoding and the table manifest structure."

### 2.2.4 manifest 范式 · 三层树 vs 二维

#### Iceberg 三层树

```mermaid
graph LR
  M[metadata.json<br/>schema + partition + snapshots] --> ML[Manifest List<br/>snap-id-xxx.avro]
  ML --> MA1[Manifest 1<br/>file_path + partition + col stats]
  ML --> MA2[Manifest 2]
  MA1 --> DF1[Data File 1 Parquet]
  MA1 --> DF2[Delete File Position/Equality]
  MA2 --> DF3[Data File 2]
  M -.optional.-> P[Puffin<br/>theta-sketch / deletion-vector]
```

关键性质 `[iceberg-spec-source.md §Overview]`：

- Manifest 可跨 Snapshot 复用 → 写放大低；
- Manifest 内自带 partition stats → manifest list 层可剪枝；
- 元数据全用 Avro 序列化。

#### Lance 二维 fragment × data file

```mermaid
graph LR
  Mn[Manifest<br/>fields + fragments + version] --> F1[Fragment 1<br/>id=0]
  Mn --> F2[Fragment 2<br/>id=1]
  F1 --> DF1[DataFile<br/>cols 0-2]
  F1 --> DF2[DataFile<br/>cols 3-5]
  F1 --> DV1[DeletionFile<br/>roaring bitmap]
  F2 --> DF3[DataFile<br/>cols 0-5]
  Mn -.transactional.-> ID[Indices Section<br/>vector / scalar / FTS]
```

关键性质 `[lancedb__format-table.html §Fragments / §Data Evolution]`：

- Fragment 是行的水平切片；每个 fragment 可有多个 data file，每个 data file 存列子集；
- **加列 = 给每个 fragment 加新 data file**，不重写已有列 → "data evolution"；
- DeletionFile 支持 Arrow IPC（稀疏）或 Roaring Bitmap（密集）；
- Manifest 内引用 Index Section，索引随 Snapshot 演化。

Lance 二维设计的杀手锏是 "data evolution" `[lancedb__format-table.html §Data Evolution]`：

> "This fragment design enables a new concept called data evolution, which means efficient schema evolution (add column, update column, drop column) with backfill. For example, when adding a new column, new column data are added by appending new data files to each fragment, with values computed for all existing rows in the fragment. There is no need to rewrite the entire table to just add data for a single column."

对比 Iceberg 加列：metadata 改一下就行（0 数据重写）；但若要 **backfill 旧行的列值**，Iceberg 必须重写整张表，Lance 只需 append 新 data file 到每个 fragment。对 Embedding 重算这种场景，Lance 的优势是数量级的。

### 2.2.5 适用场景矩阵

| 场景 | Iceberg 适配度 | Lance 适配度 | 备注 |
|---|---|---|---|
| **BI 查询（聚合 + 过滤）** | ★★★★★ | ★★★ | Iceberg 生态最完整；Lance 也能 SQL 但 BI 不是它主战场 |
| **流式入湖（CDC / upsert）** | ★★★★ | ★★★ | Iceberg v2 MoR + v3 DV 成熟；Lance 用 deletion file + merge-insert |
| **ML 训练（按行采样）** | ★★ | ★★★★★ | Iceberg 行级采样要全文件 scan；Lance row id 直读 |
| **向量检索（ANN）** | ★★（Puffin 提案中） | ★★★★★ | Lance 原生向量索引；Iceberg 等社区标准 |
| **多模存储（image/audio/video）** | ★★ | ★★★★★ | Lance 自带变长 Blob API；Parquet 不擅长 |
| **多引擎互操作** | ★★★★★ | ★★★ | Iceberg 7+ 引擎读；Lance 引擎数较少但 API 开放 |
| **跨云 / 多租户** | ★★★★★ | ★★★ | Iceberg REST Catalog + Vended Credentials 成熟；Lance 也在补 |
| **Time-travel / Branch** | ★★★★ | ★★★ | Iceberg v2+ branch/tag；Lance 也有但生态较新 |
| **小到中型表（<1亿行）** | ★★★★ | ★★★★ | 两者都够用，看团队偏好 |
| **超大规模事实表（PB 级）** | ★★★★★ | ★★★ | Netflix PB 级 Iceberg 已验证；Lance 仍在规模爬坡 |
| **Embedding 重算频繁** | ★★ | ★★★★★ | Lance 的 data evolution 优势压倒性 |

### 2.2.6 选型决策一句话

如果团队 90% 工作负载是 BI/SQL + 流式入湖 + 事实表 PB 级 → **Iceberg**，选 v3 + REST Catalog + Polaris/Unity，主流引擎通吃。

如果团队以 ML 训练 / RAG / 多模检索为主，且愿意接受新生态 → **Lance**，从 LanceDB 嵌入式起步，跨模 join 与 time-travel RAG 一站到位。

如果两边都重 → **A + C 或 B + C 共存**：BI 事实表用 Iceberg，多模向量用 Lance 或独立 Milvus，统一治理通过 Catalog `[lakehouse-wiki__lake-plus-vector §Decision Framework]`。

### 2.2.7 共同的协议演化风险

两条主线在 2025-2027 期间都面临协议演化：

| 演化项 | Iceberg | Lance |
|---|---|---|
| 向量索引协议 | Puffin vector blob 待标准化 | v2 已稳定但仍在加新索引类型 |
| 行级并发 | v3 row lineage 落地中 | stable row id + lineage 已有 |
| 多模类型 | v3 加 variant / geometry / geography | Blob API + Extension Arrays |
| 加密 | v3 表级密钥 + Parquet Modular Encryption | 列级加密待补 |
| Catalog 协议 | REST Catalog spec 1.5+ Scan Planning | REST Catalog + Directory Catalog 双形态 |

意味着选型不能只看 2026 年的快照，要看协议路线图。一个粗略的判据：**协议稳定优先选 Iceberg（spec 已成型）；能力扩展优先选 Lance（栈式 spec 演化灵活）**。

## 2.3 陷阱与边界

**陷阱 1 · 用 BI 标准 critique Lance。** 比如"Lance 生态不如 Iceberg"——正确，但 Lance 的目标不是替代 Iceberg 在 BI 场景的地位。Lance 解决的是"多模 + 向量 + 随机访问"，BI 是 Iceberg 的主场。在 Lance 主场里 critique Iceberg 同样不公道："Iceberg 不能高效做向量检索"——正确，但 Iceberg 没想干这事。

**陷阱 2 · 把 Lance 当 Parquet 替代。** Lance 文件格式 ≠ Parquet 替代品。Lance 是"表格式 + 文件格式 + 索引 + Catalog"整套栈，文件格式只是其中一层。把它当文件格式对比 Parquet 会忽略它的表/索引/Catalog 一体化价值。

**陷阱 3 · 等 Iceberg vector blob 标准落地再选型。** 标准化通常需要 2-3 年。如果你的 RAG 业务 2026 就要上线，等不起。用 Lance 或独立 Vector DB + Catalog 统一是更现实路径。

**陷阱 4 · 同时跑 Iceberg 和 Lance 但不统一 Catalog。** 两套表分别由不同 Catalog 管，权限和血缘全断。社区方案是 Polaris / Unity / Gravitino 同时支持两边 `[lakehouse-wiki__iceberg-rest-catalog §5]`。

**边界 · 两条主线并非二选一。** 大型团队的真实状态是 Iceberg + Lance 共存：BI 事实表用 Iceberg，多模向量用 Lance，治理通过统一 Catalog。课程 Part VIII（M19-M21）会展开这种混合部署的演进路径。

## 2.4 参考文献列表

本地来源：
- `specs/lance/lancedb__format-overview.html` §Architecture Overview, §File Format, §Table Format, §Index Formats, §Catalog Specs
- `specs/lance/lancedb__format-file.html` §No Row Groups, §Random-Access-Friendly Encoding, §Disk Pages, §Column Descriptors, §Reading Strategy
- `specs/lance/lancedb__format-table.html` §Overview, §Two-Dimensional Storage, §First-Class Indices, §Manifest, §Schema & Fields, §Fragments, §Data Evolution, §Deletion Files, §Row Lineage
- `specs/iceberg/apache-iceberg__spec-source.md` §Version 3, §Goals, §Overview, §Optimistic Concurrency, §Row-level Deletes
- `wikis/lakehouse-wiki__iceberg.md` §Section 3 Mechanism 5 (Puffin), Mechanism 6 (v3), Mechanism 11 (Encryption)
- `wikis/lakehouse-wiki__lake-plus-vector.md` §Three Implementation Paradigms, §Decision Framework
- `wikis/lakehouse-wiki__iceberg-rest-catalog.md` §5 兼容矩阵

外部参考：
- Apache Iceberg Project, *Iceberg Table Spec*, v3（2025-06 ratify）
- LanceDB Project, *Lance Lakehouse Format Specification*, v2

<div style="page-break-after: always;"></div>

# Module 3 · 物理存储与对象存储语义

> 课程 Part II · 基础层
> 关联模块：M1（8 层架构 L1）→ M4（列式文件格式）→ M11（Catalog）

## 3.1 开篇 Why

L1 物理存储在 8 层架构里看似最"沉底"——它就是个放字节的地方。但 Lakehouse 这一栈的所有协议选择都直接被 L1 的语义约束反向塑形：

- Iceberg 为什么用"metadata.json 原子切换"而不是文件锁？因为对象存储没有目录级原子 rename；
- Iceberg spec 为什么要求"O(1) remote calls to plan the files for a scan" `[iceberg-spec-source.md §Goals]`？因为对象存储的 LIST 是 O(n) 且贵；
- REST Catalog 为什么搞 Vended Credentials？因为对象存储的 IAM 是云厂商各自的；
- Lance 为什么自造文件格式而不是用 Parquet？因为对象存储的"大 page + 部分页读"比"row group + 顺序读"更适配云对象存储的访问模式 `[lancedb__format-file.html §Disk Pages]`。

本模块拆解三件事：(1) 对象存储 vs 块存储 vs 文件存储的语义差异；(2) S3 / OSS / GCS 各自的语义陷阱；(3) 存算分离的代价与补偿手段。

## 3.2 主体 How

### 3.2.1 三类存储抽象 · 一张表说清

| 维度 | 块存储 (EBS / 本地 NVMe) | 文件存储 (EFS / NAS / HDFS) | 对象存储 (S3 / OSS / GCS) |
|---|---|---|---|
| **寻址单位** | 固定大小块（512B-4KB） | 文件路径 + 字节偏移 | object key（整体不可变） |
| **随机写** | 支持 | 支持（POSIX） | 不支持（写一次） |
| **追加写** | 支持 | 支持 | 不支持（需重写整个 object） |
| **原子 rename** | 文件系统支持 | 支持 | **不支持**（S3 等"伪 rename"是 copy+delete） |
| **目录 listing** | 不适用 | O(n) | O(n) 且**强一致但慢** |
| **元数据** | inode | POSIX 元数据 | 自定义 metadata（key-value，受限大小） |
| **一致性** | 强一致 | 强一致 | S3 2020 后强一致；OSS / GCS 视配置 |
| **典型吞吐** | GB/s 级，受限于单盘 | GB/s 级，受限于集群 | GB/s 级，但**listing 慢** |
| **成本（每 GB 月）** | 高（$0.10-0.50） | 中（$0.30-1.0） | 低（$0.023 标准 / $0.004 归档） |
| **典型用途** | 数据库 / 临时数据 | 共享文件系统 | 湖 / 备份 / 静态网站 |

维基百科对对象存储的定义 `[wikipedia__object-storage]`：

> "Object storage (also known as object-based storage) is a computer data storage architecture that manages data as objects, in contrast to other storage architectures like file systems which manage data as a file hierarchy, and block storage which manages data as blocks within sectors and tracks."

每个对象由三部分：**数据本身** + **可变长的自定义 metadata** + **全局唯一 key**。API 通常是 REST 风格的 CRUD（PUT / GET / DELETE / LIST）。

### 3.2.2 对象存储语义的关键陷阱

把对象存储当文件系统用是 Lakehouse 最常见的反模式。下面是五个最容易踩的陷阱：

#### 陷阱 1 · listing 一致性

S3 在 2020 年 8 月之后才提供 "strong read-after-write consistency"（包括 list-after-write）。但 OSS / GCS / Azure Blob 各自配置不一，跨云部署时务必查证。即使强一致，**list 的延迟仍然高于 GET**，且大 prefix 的 list 仍然是 O(n) 次 API 调用。

Iceberg spec 之所以坚持"scan planning 用 O(1) calls" `[iceberg-spec-source.md §Goals]`，就是为了绕过 listing——manifest 树用元数据文件指针链而非目录 list。Lance 也采用同样思路——manifest 直接列出所有 fragment 文件路径，不依赖目录 list `[lancedb__format-table.html §Manifest]`。

#### 陷阱 2 · etag 不可用作业务版本

S3 etag 在普通 PUT 时是 MD5；但在 multipart upload 时是"分块 MD5 拼接 + -N 后缀"，**不等于文件 MD5**。Iceberg 的 commit 校验不依赖 etag，而是依赖 manifest 内记录的 file-path + file-size + 任意自定义元数据。Lance 也类似。

社区常见错误：用 etag 做幂等性判断（"如果 etag 没变就不重写"）。这在 multipart 上会错。

#### 陷阱 3 · conditional write 不等于 CAS

S3 在 2024 年才正式 GA 了 `If-Match` / `If-None-Match` 条件 PUT（基于 etag）。这给"对象存储原生 CAS"带来了可能，但要注意：

- 仅适用于"同 key"的条件写；
- 不跨 key；
- 不原子跨多个 object。

所以 Iceberg 的 commit 还是要靠 Catalog 持有"指针 → metadata.json"的 CAS，而不是直接对 metadata.json 做 conditional PUT（虽然技术上可以，但实现选择通常更倾向走 Catalog）。

#### 陷阱 4 · atomic rename 不存在

HDFS 时代 Hive 把 commit 实现为"写 _tmp 后 rename 到正式路径"，因为 HDFS rename 是原子的。S3 的"rename"是 copy + delete 两次操作，**不原子**——并发 commit 时会出现"两个 writer 都看到了空目标，于是都成功 rename"的脏状态。

Iceberg spec 明确说 `[iceberg-spec-source.md §File System Operations]`：

> "Tables do not require rename, except for tables that use atomic rename to implement the commit operation for new metadata files."

即"如果文件系统不提供 rename，commit 必须走另一条路"。这条路就是 Catalog 的 CAS。

#### 陷阱 5 · 不可变 object 导致的"删除延迟"

DELETE 在对象存储是逻辑删除；真正释放空间依赖 lifecycle policy。Iceberg 的 `expire_snapshots` + `remove_orphan_files` 就是为了把"逻辑删除"显式化为"可被回收" `[lakehouse-wiki__iceberg §Section 6]`。漏掉这一步会让存储成本悄悄翻倍。

### 3.2.3 S3 / OSS / GCS 语义差异矩阵

| 语义 | AWS S3 (2024+) | 阿里云 OSS | Google Cloud Storage | Azure Blob (Gen2) |
|---|---|---|---|---|
| **read-after-write 一致性** | 强一致（含 list） | 强一致 | 强一致 | 强一致 |
| **conditional PUT** | `If-Match` / `If-None-Match` GA 2024 | 基于 x-oss-copy-source-if-match | `ifGenerationMatch` | `If-Match` / `If-None-Match` |
| **multipart upload** | 支持，etag 不是 MD5 | 支持，etag 行为同 S3 | 支持，etag 是 md5 + 多段拼接 | 支持，block list |
| **批量 delete** | 1000 keys / 请求 | 1000 keys / 请求 | 100 keys / 请求 | 256 / 请求 |
| **list API** | GET Bucket v2 | GetBucket (list-objects) | listObjects | listBlobsFlat |
| **目录层级** | 仅 key prefix | 仅 key prefix | 仅 key prefix | 真目录（Gen2 hierarchical） |
| **典型 commit 方案** | Conditional PUT 或 Catalog CAS | Catalog CAS | Conditional PUT 或 Catalog CAS | Catalog CAS |
| **跨 region 复制** | CRR 跨 region | 跨 region 复制 | turbo replication | GRS |

### 3.2.4 存算分离的代价与补偿

存算分离（disaggregated storage and compute）是 Lakehouse 的物理基础：存储在对象存储（按 GB 计费、低成本、容量无限），计算在弹性集群（按 vCPU 计费、按需扩展）。但分离不是免费午餐：

| 代价 | 表现 | 补偿手段 |
|---|---|---|
| **网络 I/O 放大** | 计算节点要拉远端字节，单次 scan 跨网络 | 引擎层向量化 + 本地 SSD 缓存（Iceberg / Lance 都支持）|
| **元数据访问延迟** | 每次查询都要 GET metadata + manifest list + manifest | 客户端元数据缓存（Iceberg 原生 TTL 30s-5min）`[lakehouse-wiki__iceberg-rest-catalog §4]` |
| **commit throughput 上限** | Catalog 是单一 CAS 点 | 客户端按 ID 限流 commit QPS + exponential backoff + rebase `[lakehouse-wiki__iceberg-rest-catalog §7]` |
| **小文件爆炸** | 大量小文件 → 元数据膨胀 + listing 慢 | 定期 `rewrite_data_files` + 目标文件大小 256-512MB `[lakehouse-wiki__iceberg §Section 6]` |
| **跨 region 流量费** | 跨 region 读 → 出口流量费 | 同 region 部署计算集群 + 生命周期 tiering 到归档 |

#### 典型部署拓扑

```
[计算集群 / Spark / Trino / LanceDB]
        |
        | (HTTPS + Bearer token)
        v
[REST Catalog Service (Polaris/Unity/Nessie)] --- CAS ---> [元数据 DB (Postgres/MySQL)]
        |
        | (Vended Credentials → STS 临时 token)
        v
[对象存储 S3/OSS/GCS]
        |
        +--- data/ (Parquet / Lance / ORC)
        +--- metadata/ (metadata.json / manifest.avro)
        +--- puffin/ (sidecar 索引)
```

REST Catalog 在这里扮演两个角色 `[lakehouse-wiki__iceberg-rest-catalog §2-§3]`：

1. **元数据访问的协议端点**：`load_table` / `commit_table` 等标准化 API；
2. **凭证代理**：通过 AWS STS（或对应云的 IAM）签发限定到该表的临时 token（Vended Credentials），客户端不持有长期 S3 Key。

#### Vended Credentials 的细节

Vended Credentials 是 REST Catalog 的关键安全设计 `[lakehouse-wiki__iceberg-rest-catalog §3 机制 1]`：

```
客户端 → REST Catalog（带 OAuth Bearer）
              ↓
              判定权限范围
              ↓
              AWS STS AssumeRole（限定到该表 S3 prefix）
              ↓
              返回临时 token（TTL ~15 min）
              ↓
客户端 ← 临时 token
客户端 → S3 直读
```

收益：每表独立 token + 每次访问有审计链 + 多租户隔离。代价：每 15 min 要刷一次 token，引擎层需要 prefetch。

### 3.2.5 Scan Planning · 从客户端到服务端的转移

随着表规模扩大，客户端下载 metadata.json + manifest list + manifest 的成本会上升。Iceberg REST Catalog 1.5+ 引入了 Scan Planning 端点 `[lakehouse-wiki__iceberg-rest-catalog §3 机制 3]`：

```
POST /v1/{prefix}/namespaces/{ns}/tables/{table}/plan
body: { snapshot-id, filter, case-sensitive }
response: { plan-tasks: [...] }
```

服务端完成剪裁、split 生成，客户端只拿到"该读哪些 file 的哪些 row range"。这把存算分离从"网络放大"进一步推向"元数据也分离"：

| 阶段 | 客户端职责 | 服务端职责 |
|---|---|---|
| **传统 REST Catalog** | 下载 metadata + 剪裁 + 生成 split | 持指针 + CAS |
| **Scan Planning** | 执行 split | 剪裁 + split 生成 + 用服务端私有索引 |

收益：

- 客户端不下载元数据 → 移动 / 边缘场景可行；
- 服务端可用 Bloom / 额外索引做更精确剪裁；
- 多租户元数据不完全暴露 → 安全收益。

风险：

- 服务端成本上移；
- 客户端和服务端升级不同步 → `/v1/config` 协商至关重要 `[lakehouse-wiki__iceberg-rest-catalog §7]`。

### 3.2.6 性能基线

来自 Lakehouse Wiki 的工业基线 `[lakehouse-wiki__iceberg-rest-catalog §5]` `[lakehouse-wiki__iceberg §Section 4]`：

| 操作 | 典型延迟 |
|---|---|
| Load Table（读 metadata） | 5-30 ms（含 REST 一跳 + 元数据 DB） |
| Commit（CAS 成功） | 10-100 ms |
| Commit（冲突重试） | 每次 +数十 ms |
| Scan Planning（服务端） | 大表数百 ms（替代客户端秒级下载 manifest） |
| 单 Parquet 文件 scan | 100+ MB/s（单 executor） |
| Planning 10M 文件表 | Iceberg 数百 ms vs Hive LIST 分钟级 |
| commit QPS（单 REST 节点） | 1k-5k |
| 元数据 DB 健康 | 10k+ 表 |
| 单表最大规模 | PB 级（Netflix 案例） |

## 3.3 陷阱与边界

**陷阱 1 · 用 EFS / NFS 当湖底。** 文件存储看似"POSIX 兼容、好迁移"，但容量无限 + 极低单 GB 成本的优势都没了；且 POSIX 元数据操作跨网络开销大。除非有强 POSIX 依赖（如某些 HPC 工作流），否则不要用文件存储当湖底。

**陷阱 2 · 把 Catalog 当元数据存储。** Catalog 持的是"指针 → metadata.json"，**不存**字段统计、不存 partition 数据、不存 ACL（ACL 在治理系统里）。把 Catalog 当数据库用是反模式，commit QPS 会撞天花板。

**陷阱 3 · 跨 region 部署计算集群。** 数据在 region A，计算在 region B，每次 scan 跨 region 网络往返 + 出口流量费。代价常常超过计算节点的节省。

**陷阱 4 · Vended Credentials 配错。** 客户端依然持有长期 S3 Key "以防万一" → 权限泄漏风险。审计应明确禁止长期凭证出环境。

**陷阱 5 · 多 Catalog 混用。** Spark 用 HMS，Trino 用 Glue，Flink 用 REST——commit 不一致，脏 commit / 找不到表 / 元数据漂移。统一到 REST Catalog 是 2024+ 的共识 `[lakehouse-wiki__iceberg-rest-catalog §1]`。

**边界 · 对象存储不擅长的工作负载。** 极高 QPS 点查（每秒 10 万+）、极低延迟（<10ms）、强事务（跨多对象原子写）——这些都不是对象存储的场。需要它们时要么走专门引擎（Lakebase / HTAP / Redis 缓存层），要么走块存储 + 关系库。

## 3.4 参考文献列表

本地来源：
- `wikis/wikipedia__object-storage.html` §Architecture, §Differences between key-value and object stores, §Implementation
- `wikis/lakehouse-wiki__iceberg-rest-catalog.md` §1, §2, §3, §4, §5, §7
- `wikis/lakehouse-wiki__iceberg.md` §Section 2 (Architecture), §Section 4 (Performance), §Section 6 (Maintenance)
- `specs/iceberg/apache-iceberg__spec-source.md` §Goals, §File System Operations, §File Locations in Metadata
- `specs/lance/lancedb__format-file.html` §Disk Pages, §No Row Groups, §Reading Strategy
- `specs/lance/lancedb__format-table.html` §Manifest, §External Manifest Store

外部参考：
- Apache Iceberg Project, *Iceberg Table Spec*, §File System Operations
- AWS, *S3 Strong Read-After-Write Consistency* (2020-08 announcement)
- Project Polaris / LanceDB REST Catalog specs
- *Exploiting Cloud Object Storage for Concurrent Data Processing* (TU München, VLDB 2023) — 本地 PDF 暂未提取，可用 wikis 替代

<div style="page-break-after: always;"></div>

# Module 4 · 列式文件格式族

> 课程 Part II · 基础层
> 关联模块：M1（8 层架构 L2）→ M3（对象存储）→ M2（Iceberg vs Lance）→ M7（Lance 深度剖析）

## 4.1 开篇 Why

L2 文件格式层是"存什么字节、怎么编码、怎么索引、怎么加密"的关键层。Lakehouse 选择 Parquet / ORC / Lance 哪一个，直接决定后续四个能力边界：

1. **scan throughput** —— 列式压缩比与向量化读路径决定；
2. **随机访问延迟** —— 行组 / page / 行号设计决定；
3. **predicate pushdown 效率** —— Page Index / Bloom Filter / 统计粒度决定；
4. **加密粒度** —— 列级 / 文件级 / footer 级。

本模块聚焦三种**磁盘列式文件格式**：Parquet（最普及，Iceberg/Delta 默认）、ORC（Hive 生态）、Lance（AI/ML/向量原生）。三者设计哲学截然不同——Parquet 优化"大扫描"、ORC 优化"Hive 兼容+列级加密"、Lance 优化"随机访问+ML 训练采样"。Arrow 与 Avro 不是列式磁盘格式：Arrow 是内存列式格式（Parquet 的伴随层），Avro 是行式序列化格式（Iceberg manifest / Hudi log 的元数据底层），二者在 §4.5、§4.6 单独介绍原理。

Iceberg v1/v2/v3 默认底层文件是 Parquet / ORC / Avro 三选一 `[iceberg-spec-source.md §Version 1]`。Lance 自造文件格式，不依赖 Parquet `[lancedb__format-file.html §Lance File Format]`——这意味着 L2 的选型不仅关乎"压缩比"，还关乎"上层协议能不能用某些能力"：比如 Lance 的"无 row group + 大 page"是 Lance 表格式行号一等公民的物理基础（详见 M7）。

## 4.2 主体 How

### 4.2.1 Parquet · 三级结构与 Dremel 编码

Parquet 是 Apache 顶级项目，由 Twitter + Cloudera 在 2013 年发起，使用 Google Dremel 论文的 record-shredding-and-assembly 算法处理嵌套数据 `[apache-parquet__format-readme.md §Motivation]`：

> "Parquet is built from the ground up with complex nested data structures in mind, and uses the record shredding and assembly algorithm described in the Dremel paper."

#### 4.2.1.1 三级结构

```
┌────────────────────────────────────────────┐
│ 4-byte magic "PAR1"                        │
├────────────────────────────────────────────┤
│ Row Group 1                                │
│   ├── Column Chunk 1 (col A)               │
│   │     ├── Data Page 1 (encoded+compressed)│
│   │     ├── Data Page 2                    │
│   │     └── Dictionary Page (optional)     │
│   ├── Column Chunk 2 (col B)               │
│   └── Column Chunk N (col N)               │
├────────────────────────────────────────────┤
│ Row Group 2 ...                            │
├────────────────────────────────────────────┤
│ Row Group M ...                            │
├────────────────────────────────────────────┤
│ File Metadata (Thrift TCompactProtocol)    │
│ 4-byte length of File Metadata (LE)        │
│ 4-byte magic "PAR1"                        │
└────────────────────────────────────────────┘
```

三层定义（来自 spec glossary）`[apache-parquet__format-readme.md §Glossary]`：

- **Row group**：行的水平分区；一个 row group 对每个列恰好有一个 column chunk；推荐 512MB-1GB；
- **Column chunk**：单列在某 row group 的数据；保证文件内连续；
- **Page**：column chunk 内的最小不可分割单元（压缩 + 编码粒度）；推荐 8KB（顺序读最小单位，不是 IO chunk）。

读写单位映射 `[apache-parquet__format-readme.md §Unit of parallelization]`：

| 操作 | 单位 |
|---|---|
| MapReduce 并行 | File / Row Group |
| I/O | Column chunk |
| Encoding / Compression | Page |

#### 4.2.1.2 嵌套编码 · Definition & Repetition Levels

Parquet 用 Dremel 的两个 level 处理嵌套 `[apache-parquet__format-readme.md §Nested Encoding]`：

- **Definition Level**：路径上有多少个 optional 字段是"defined"的；
- **Repetition Level**：值在哪一层 repeated 字段上重复。

Null 不存数据，只存 definition level。例如非嵌套 schema 中 1000 个 NULL，只编码 `(0, 1000 次)` 的 RLE，没有数据字节 `[apache-parquet__format-readme.md §Nulls]`。

#### 4.2.1.3 Encodings · 主流七种

Parquet 支持的编码 `[apache-parquet__encodings.md §Supported Encodings]`：

| Encoding | Enum | 适用类型 | 一句话 |
|---|---|---|---|
| Plain | 0 | 全部 | 直接小端字节流，兜底 |
| Dictionary (RLE_DICTIONARY) | 8 | 全部 | 字典 + RLE 编码的索引；高重复列优势巨大 |
| RLE / Bit-Packing Hybrid | 3 | BOOLEAN, Dictionary 索引 | 重复值长 run + 短字宽 bit-packing 混合 |
| Delta Binary Packed | 5 | INT32, INT64 | 单调递增 / 递减整数列（时间戳主键） |
| Delta Length ByteArray | 6 | BYTE_ARRAY | 长度前缀 delta + 字节 |
| Delta ByteArray | 7 | BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY | 字符串 delta 编码 |
| Byte Stream Split | 9 | INT32, INT64, FLOAT, DOUBLE, FIXED_LEN_BYTE_ARRAY | 把所有值的第 N 字节拼一起，浮点高熵场景 |
| Bit-Packed (deprecated) | 4 | levels | 旧版，被 RLE 取代 |

要点：Dictionary 是默认尝试的；如果字典太大（distinct > 10^5），fallback 回 Plain `[wikipedia__apache-parquet]`：

> "Parquet has an automatic dictionary encoding enabled dynamically for data with a small number of unique values (i.e., below 10^5) that enables significant compression and boosts processing speed."

spec 表述为"If the dictionary grows too big, whether in size..." `[apache-parquet__encodings.md §DICTIONARY]`——具体阈值由实现决定，10^5 是 Wikipedia 引用的常见参考值。

#### 4.2.1.4 Page Index · 跳过 page 而不解压

旧版 Parquet 的统计在 DataPageHeader 内，要"是否跳过 page"必须先读 page header → 实际读 column chunk 大部分字节。Page Index 是新增的两个 per-column 结构 `[apache-parquet__page-index.md §Technical Approach]`：

| 结构 | 作用 |
|---|---|
| **ColumnIndex** | 按 page 列出 min/max，用于 predicate 命中哪些 page |
| **OffsetIndex** | 按 page 列出 row range + 文件偏移，用于跨列对齐跳过 |

收益 `[apache-parquet__page-index.md §Goals]`："A single-row lookup in a row group based on the sort column of that row will only read one data page per retrieved column."Page Index 存在 footer 附近，reader 不做选择性扫描时不付费。spec 还明确：reader 支持 ColumnIndex 后**不应**再用 page-level statistics `[apache-parquet__page-index.md]`——二者互斥，避免重复元数据。

#### 4.2.1.5 Bloom Filter · Split Block Bloom Filter

Parquet 的 Bloom Filter 用于"高基数列的 predicate pushdown"——当字典太大但 min/max 不够细时 `[apache-parquet__bloom-filter.md §Problem statement]`：

> "Bloom filters are small compared to dictionaries, they can be used for predicate pushdown even in columns with high cardinality and when space is at a premium."

Parquet 选定的实现是 **Split Block Bloom Filter (SBBF)**：每个 block 256 bit，分为 8 个 32-bit word；每个 word 用 8 个固定"盐"奇数常量乘后取高位得到 bit 位置 `[apache-parquet__bloom-filter.md §Technical Approach]`。

特性：响应"definitely no"或"probably yes"；无 false negative；空间紧凑；CPU 友好（SIMD 友好）。SBBF 在 spec 中通过 `BloomFilterHeader` Thrift 结构描述，offset 记录在 `ColumnMetaData.bloom_filter_offset`，长度由 `bloom_filter_length`（2.10+ 新增）提供以支持单次 IO 读完。详细算法（SALT 常量、mask 函数、FPP 表、AAD 模块类型 8/9）在 **M9** 展开，本模块只提"Parquet 内置了 SBBF 作为可选 sidecar"。

#### 4.2.1.6 Encryption · Modular Encryption

Parquet 1.11+ 引入 Modular Encryption，把 page / page header / column index / offset index / bloom filter / footer 都视为可独立加密的 "module" `[apache-parquet__encryption.md §3 Technical Approach]`：

> "Parquet files are comprised of separately serialized components ... Parquet encryption mechanism denotes them as 'modules' and encrypts each module separately – making it possible to fetch and decrypt the footer, find the offset of required pages, fetch the pages and decrypt the data."

关键设计点：

| 维度 | 选择 |
|---|---|
| 算法 | AES-GCM（authenticated，默认） / AES-CTR（更快但无完整性） |
| 密钥粒度 | 列级 + footer 级，可不同密钥 |
| 部分加密 | 只加密敏感列，其他列明文 |
| Footer 保护 | 全加密 / 部分保护（明文 footer + 签名）让旧 reader 仍能读不敏感列 |
| Nonce | RBG 随机 12 字节（96 bit），符合 NIST SP 800-38D |
| 调用上限 | 单 key 不超过 2^32 次模块加密（NIST 限制） |

Module AAD（Additional Authenticated Data）由 prefix + suffix 拼接，suffix 编码模块内部身份（如 row group idx、column idx、module type）。Bloom Filter 两个 module 的 AAD type 分别为 8（Header）和 9（Bitset），详见 M9。

Iceberg v3 把"表级密钥 + Parquet Modular Encryption"绑成端到端方案 `[lakehouse-wiki__iceberg §Section 3 Mechanism 11]`——manifest 记录每文件的加密元数据，外部 KMS 管 KEK，每文件有独立 DEK。这对金融 / 合规场景是必备能力。

### 4.2.2 ORC · Hive 生态的列式格式

ORC（Optimized Row Columnar）由 Hive 0.11 引入，目标是改进 RCFile。和 Parquet 的核心差异 `[apache-orc__spec-v2.html §Motivation]`：

| 维度 | Parquet | ORC |
|---|---|---|
| 起源 | Twitter + Cloudera | Hive (Apache) |
| 嵌套编码 | Dremel (definition/repetition level) | 类型树 pre-order traversal |
| 文件结构 | Row Group → Column Chunk → Page | **Stripe → Index / Data / Stripe Footer** |
| 元数据序列化 | Thrift | Protocol Buffers |
| 行组大小 | 推荐 512MB-1GB | Stripe ~250MB |
| 页大小 | 8KB 推荐 | Stream 内动态 |
| 压缩 | snappy / gzip / LZO / brotli / zstd / LZ4 | zlib / snappy / zstd / LZ4 |
| Page Index | ColumnIndex + OffsetIndex（独立结构） | **Index Group**（在 stripe 头部，与 data 同区） |
| 加密 | Modular Encryption | 列级 AES/CTR（1.6+）+ Data Mask |
| 主要生态 | Spark / Iceberg / Delta | Hive / Presto / Hive-compatible 系 |

#### 4.2.2.1 Stripe 结构

ORC Stripe 结构 `[apache-orc__spec-v2.html §Stripe Information]`：

```
[Header "ORC"]
[Stripe 1]
  ├── Index Group (索引流：min/max/count/bloom)
  ├── Data Group (列数据流：PRESENT / DATA / LENGTH / etc.)
  └── Stripe Footer (编码 + 流目录)
[Stripe 2 ...]
[Stripe N ...]
[File Footer (Protobuf) + Column Statistics + Stripe Statistics]
[Postscript + 1-byte PS length]
```

Stripe 是 ORC 的"独立单元" `[apache-orc__spec-v2.html §Stripe Information]`：

> "Each stripe is self contained and may be read using only its own bytes combined with the file's Footer and Postscript."

Stripe 内三段（Index / Data / Footer）按列分流，列式读时只读所需列的 stream。Stripe 之间不重叠行（"Each stripe contains only entire rows so that rows never straddle stripe boundaries"）。

#### 4.2.2.2 RLEv2 · 四子编码

ORC 的 RLEv2 是 Hive 0.12 引入的改进 `[apache-orc__spec-v2.html §Integer Run Length Encoding, version 2]`，有 4 种子编码：

| 子编码 | 适用场景 |
|---|---|
| Short Repeat | 短重复 run |
| Direct | 直接编码 |
| Patched Base | 基数变化的整数列 |
| Delta | 单调变化 |

比 Parquet 的 RLE 更精细。但生态上 Parquet 已成主流（Iceberg / Delta / Spark 默认），ORC 主要保留在 Hive 栈和 Presto 生态。

#### 4.2.2.3 列级加密与 Data Mask

ORC 1.6+ 引入列级加密：每个 stripe 的 `StripeInformation.encryptStripeId` + `encryptedLocalKeys` 描述本 stripe 用的密钥；后续 stripe 复用前一 stripe 的 key 并递增 ID `[apache-orc__spec-v2.html §Stripe Information]`。Data Mask 是另一种治理能力——不加密，但按策略对敏感列做 mask（如 `mask_hash(email)`），供 BI 工具读取时返回脱敏值。

### 4.2.3 Lance · AI/ML 原生的列式文件格式

Lance 文件格式与 Parquet/ORC 同为磁盘列式格式，但设计目标完全不同：Parquet/ORC 优化"大扫描"，Lance 优化"随机访问 + ML 训练采样 + 向量检索 follow-up read"。Lance 不依赖 Parquet，从底层自造 `[lancedb__format-file.html §Lance File Format]`：

> "The Lance file format is a columnar container optimized for cloud object stores, random access, and Arrow-native processing. It deliberately focuses on page layout and encoding mechanics, while leaving table semantics and search structures to higher layers."

> 本节只覆盖 Lance **File Format**（物理层）。Lance **Table Format**（Fragments / Manifest / Two-Dimensional Storage / Data Evolution）和 **Index Formats**（Scalar / Vector / FTS）见 **M7**。

#### 4.2.3.1 文件整体结构示意图

Lance 文件采用"数据在前、元数据在尾"的布局，文件尾部的元数据自底向上分为四段：Column Metadatas → CMO Table → GBO Table → Fixed-size Footer。下图按 spec 中的 Detailed Overview 还原 `[lancedb__format-file.html §Detailed Overview]`：

```
┌──────────────────────────────────────────┐  ← 文件起始
│ Data Pages                                │
│   ┌──────────────────────────────────┐   │
│   │ Data Buffer 0 *                  │   │  ← 各列各 page 的二进制 buffer
│   │  (Col 0 Page 0  buffers...)      │   │     按 64 字节对齐 + 可选 padding
│   ├──────────────────────────────────┤   │
│   │ Data Buffer 1 *                  │   │
│   │  (Col 0 Page 1  buffers...)      │   │
│   ├──────────────────────────────────┤   │
│   │ ...                               │   │
│   ├──────────────────────────────────┤   │
│   │ Data Buffer BN *                 │   │  ← BN 与列数 CN 解耦
│   │  (Col CN Page K  buffers...)     │   │
│   └──────────────────────────────────┘   │
├──────────────────────────────────────────┤
│ Column Metadatas                         │  ← 每列一条 Protobuf 消息
│   ┌──────────────────────────────────┐   │
│   │ |A| Column 0 Metadata *          │   │     描述该列各 page 的
│   │  (pages: buffer_offsets,         │   │     buffer_offsets / sizes +
│   │   buffer_sizes, encoding,        │   │     encoding + 行偏移
│   │   page_row_offsets ...)          │   │
│   ├──────────────────────────────────┤   │
│   │ Column 1 Metadata *              │   │
│   ├──────────────────────────────────┤   │
│   │ ...                               │   │
│   ├──────────────────────────────────┤   │
│   │ Column CN Metadata *             │   │
│   └──────────────────────────────────┘   │
├──────────────────────────────────────────┤
│ Column Metadata Offset Table (CMO)       │  ← 列元数据的位置索引
│   ┌──────────────────────────────────┐   │
│   │ |B| Column 0 Metadata Position * │   │     (position, size) × CN
│   │     Column 0 Metadata Size       │   │
│   ├──────────────────────────────────┤   │
│   │ ...                               │   │
│   ├──────────────────────────────────┤   │
│   │ Column CN Metadata Position      │   │
│   │     Column CN Metadata Size      │   │
│   └──────────────────────────────────┘   │
├──────────────────────────────────────────┤
│ Global Buffers Offset Table (GBO)        │  ← 全局 buffer 的位置索引
│   ┌──────────────────────────────────┐   │
│   │ |C| Global Buffer 0 Position *   │   │     存 schema / 文件级索引
│   │     Global Buffer 0 Size         │   │     /列统计等辅助数据
│   ├──────────────────────────────────┤   │
│   │ ...                               │   │
│   ├──────────────────────────────────┤   │
│   │ Global Buffer GN Position        │   │
│   │     Global Buffer GN Size        │   │
│   └──────────────────────────────────┘   │
├──────────────────────────────────────────┤  ← 固定大小 Footer (文件尾)
│ Footer (fixed-size, little-endian)       │
│   A u64: Offset to column meta 0         │  ← 指向 Column 0 Metadata
│   B u64: Offset to CMO table             │  ← 指向 CMO Table 起点
│   C u64: Offset to GBO table             │  ← 指向 GBO Table 起点
│   u32:    Number of global bufs          │
│   u32:    Number of columns              │
│   u16:    Major version                  │
│   u16:    Minor version                  │
│   4-byte magic "LANC"                    │  ← 文件最后 4 字节
└──────────────────────────────────────────┘
```

带 `*` 的字段表示若使用 direct I/O 需 sector 对齐（writer 可能插入 padding）。`BN`（buffer 数）与 `CN`（列数）解耦——同一列可有多个 page，同一 page 可有多个 buffer，由具体 encoding 决定。

整体布局逻辑：**"数据 → 列元数据 → 列元数据索引 → 全局 buffer 索引 → 固定 footer"**——footer 是入口，读 footer 找 CMO/GBO，再跳到 Column Metadata 找 page 描述，最后回 Data Pages 取字节。这与 Parquet 的"row group metadata 嵌在 FileMetaData 内"形成对照。

#### 4.2.3.2 五大结构的设计理念

下面自顶向下拆解每个结构"为什么这么设计"——这是 Lance 与 Parquet 在物理层最根本的差异所在。

##### (1) Data Pages · 8MB 大 page + 无 row group

**Data Pages 区**存所有列的所有 page buffer。Lance 的"page"与 Parquet 的"page"是同名不同物：

| 维度 | Parquet Page | Lance Disk Page |
|---|---|---|
| 大小 | 8KB（压缩/编码粒度） | **8MB**（IO 单元） |
| 上层结构 | 嵌在 row group × column chunk 内 | **无 row group**——每列独立 N 个 page |
| 局部读 | page 是最小不可分割单元 | **partial page read 支持**——只读 page 内所需行 |
| 取向 | 顺序扫描优化 | 随机访问 + ML 采样优化 |

Lance 团队认为 row group 概念"fundamentally harmful to performance" `[lancedb__format-file.html §No Row Groups]`：

> "We believe the concept of row groups to be fundamentally harmful to performance. If the row group size is too small then columns will be split into 'runt pages' which yield poor read performance on cloud storage. If the row group size is too large then a file writer will need a large amount of RAM since an entire row group must be buffered in memory before it can be written."

Lance 的解法：去掉 row group，每列独立 page 数，page 大到能 justify 一次独立 IO（典型 8MB），但允许 partial page read（只读 page 内所需行的子集）。结果：scan 可在任意 row 边界切分而不引入 read amplification。

##### (2) External & Global Buffers · 超大字段与辅助数据 out-of-line

Lance 的 page 通过 **absolute offset** 引用，而非"按顺序铺"——这意味着 page 之间可以插入"非 page 数据" `[lancedb__format-file.html §External Buffers]`：

> "Every page in the file is referenced by an absolute offset. This means that non-page data may be inserted amongst the pages. This can be useful for storing extremely large data types which might only fit a few rows per page otherwise. We can instead store the data out-of-line and store the locations in a page."

两类外部数据：

| 类别 | 用途 | 引用方式 |
|---|---|---|
| **External Buffers**（页间插入） | 超大变长字段（视频、大图、长文本）out-of-line，page 内只存位置指针 | page 内 buffer_offset 指向页外位置 |
| **Global Buffers**（GBO 表索引） | 文件级 schema、文件级索引、列统计等辅助数据 | footer 中 GBO 表给出 (position, size) |

收益：超大字段不会"挤爆"page（一个 page 本应放若干行，若一行就几 MB 则 page 退化为单行）；schema 等公共数据不重复存在每列 metadata 内。

##### (3) Column Metadatas · 每列一条独立 Protobuf

**Column Metadatas 区**是 Lance 文件尾的第一层元数据：每列一条独立的 Protobuf 消息，描述该列的所有 page。spec 给出 Protobuf 定义 `[lancedb__format-file.html §Column Metadata]`：

```protobuf
message ColumnMetadata {
  message Page {
    repeated uint64 buffer_offsets = 1;  // 该 page 各 buffer 的文件偏移
    repeated uint64 buffer_sizes = 2;    // 各 buffer 字节数
    // encoding 字段描述该 page 的编码方式
    // page 内首行 row_offset 用于定位行
  }
  repeated Page pages = 1;  // 该列所有 page
}
```

设计理念 `[lancedb__format-file.html §Column Descriptors]`：

> "This metadata consists of a series of 'column descriptors', which are standalone protobuf messages for each column in the file. Since each column has its own message there is no need to read all file metadata if you are only interested in a subset of the columns."

收益：**只读部分列元数据**成为一等能力——只需跳到 CMO 表取该列的 (position, size)，再读对应的 ColumnMetadata，无需把整个 footer 都读出来再过滤。这对宽表（数百列）场景显著省 IO。但 spec 也诚实指出"实操上 column descriptors 通常足够小，一次性读整个 footer 反而比多次小读便宜"——是否走"只读部分列"路径取决于列数与读取代价的权衡。

##### (4) CMO / GBO Offset Tables · 二级跳表

**CMO Table**（Column Metadata Offset）和 **GBO Table**（Global Buffers Offset）是两层位置索引：每条目存 `(position, size)`，分别指向 Column Metadatas 区与 Global Buffers 区。

设计理念：把"位置信息"与"内容"分离——ColumnMetadata 本身是 Protobuf 消息（变长），位置索引是定长 (u64, u64) 数组。reader 一次读 CMO Table 即可拿到所有列 metadata 的位置，再选择性读所需列。这种"二级跳表"是 Lance 实现"按列读元数据"的物理基础。

对照 Parquet：Parquet 的 row group metadata 嵌在 FileMetaData.thrift 结构内，要拿某列某 row group 的 metadata 必须把整个 FileMetaData 反序列化；Lance 的二级跳表把"找位置"和"读内容"分离，更细粒度。

##### (5) Fixed-size Footer · 1-2 IOPS 入口

文件最尾部是 **固定大小 Footer**——这是 Lance 文件唯一的"固定入口"，结构如下：

| 字段 | 类型 | 含义 |
|---|---|---|
| A | u64 | Offset to column meta 0（直接指向 Column 0 Metadata，绕过 CMO） |
| B | u64 | Offset to CMO table |
| C | u64 | Offset to GBO table |
| - | u32 | Number of global bufs |
| - | u32 | Number of columns |
| - | u16 | Major version |
| - | u16 | Minor version |
| - | 4-byte | magic "LANC" |

固定大小 + 文件末尾固定 magic——reader 只需从文件尾读一个 sector（本地 4KiB，云上更大）即可定位整个 metadata 区 `[lancedb__format-file.html §Reading Strategy]`：

> "A simple approach for loading the footer is to read one sector from the end (sector depends on the filesystem, 4KiB for local disk, larger for cloud storage). Then parse the footer and read the rest of the metadata (at this point the size will be known). This requires 1-2 IOPS. By storing the metadata size in some other location (e.g. table manifest) it is possible to always read the footer in a single IOP."

读取策略（典型路径）：

1. 从文件尾读一个 sector（含 magic + footer 字段）→ 校验 magic "LANC"；
2. 解析 fixed-size footer → 拿到 CMO/GBO 位置 + 列数 + 全局 buffer 数；
3. 读 CMO 表 + 所需列的 ColumnMetadata（若列少）或一次性读全部 metadata（若列多）；
4. 遍历每列的 page 列表，按行偏移定位所需 page；
5. 读 page buffer，按 encoding 解码。

共 1-2 IOPS 完成元数据加载。**优化路径**：上层 Table Manifest 若已缓存 metadata size，可单 IOP 完成。对照 Parquet：Parquet 也要读 footer（Thrift TCompactProtocol），但 Parquet 的 row group metadata 是嵌在 FileMetaData 内的；Lance 把 column descriptors 与 offset arrays 分层，使得"只读部分列元数据"成为一等能力。

#### 4.2.3.3 类型系统与 Arrow 原生

Lance 文件层本身"无类型" `[lancedb__format-file.html §Identifiers and Type Systems]`：

> "This basic container format has no concept of types. These are added later by the encoding layer. All columns are referenced by an integer 'column index'. All global buffers are referenced by an integer 'global buffer index'."

类型由 encoding layer 引入，且 1-1 对应 Apache Arrow 数据类型——这是 Lance "Arrow-native" 的物理基础。这意味着 Parquet → Arrow 要做一次类型映射转换，而 Lance → Arrow 是零拷贝映射（除编码层 decode）。schema 通常存在 global buffer 中，但文件层本身不感知——这是"文件层只管字节布局，类型由上层注入"的分离原则体现。

#### 4.2.3.4 功能分解 · 不把索引塞进文件

Lance 文件层有意不把表级统计或查询侧索引塞进基础文件 `[lancedb__format-file.html §Functional Decomposition]`：

> "The file layer does not bundle table-level statistics or query-side indices into the base file structure. Those capabilities are defined as separate index formats so they can evolve independently of the core file container."

对照：Parquet 把 Bloom Filter、Column Statistics 等塞进 footer / sidecar；Lance 把这些做成独立的 Index Format 文件（Scalar / Vector / FTS / System），由 Table Format 引用。这是 Lance "文件层 vs 表层 vs 索引层"三层分离原则的物理体现——索引可独立演化、独立 compaction、独立版本化。

#### 4.2.3.5 三大根本差异小结

Lance 与 Parquet 在物理层的三条根本性差异 `[lancedb__format-file.html §Design Goals]`：

| 维度 | Parquet | Lance |
|---|---|---|
| **Row Group** | 有（512MB-1GB） | **无**——每列独立 page 数 |
| **Page 大小** | 8KB（压缩/编码粒度） | **8MB**（IO 单元，cloud storage 友好） |
| **编码取向** | 顺序扫描优化 | **随机访问友好** |

这三条差异共同构成 Lance 在 ML 训练采样、向量检索 follow-up read、点查等随机访问场景下相对 Parquet 的根本优势——也是 M7 Lance 表格式与 M10 Lance 索引族能够成立物理基础。

### 4.2.4 三格式横向对比

| 维度 | Parquet | ORC | Lance |
|---|---|---|---|
| 起源 / 年份 | Twitter+Cloudera 2013 | Hive 0.11 (2013) | LanceDB 2023 |
| 设计取向 | 大扫描优化 | Hive 兼容 + 列级加密 | 随机访问 + ML 采样 |
| 物理 / 内存 | 物理 | 物理 | 物理 |
| 行 / 列 | 列式 | 列式 | 列式 |
| 嵌套支持 | Dremel levels | 类型树 pre-order | 嵌套 field id |
| 元数据序列化 | Thrift | Protobuf | Protobuf |
| Row Group / Stripe | Row Group 512MB-1GB | Stripe 250MB | **无 row group** |
| Page | Data Page 8KB | Stream 内动态 | Disk Page **8MB** |
| Page Index | ColumnIndex + OffsetIndex | Index Group（在 stripe 内） | 无（索引独立文件） |
| Bloom Filter | SBBF（footer sidecar） | 内置（旧版非 utf8） | 独立 Index 文件 |
| 加密 | Modular Encryption | 列级 AES/CTR | 待补 |
| 主流生态 | Spark / Iceberg / Delta | Hive / Presto | LanceDB / Lance 表 |
| 随机访问 | 中（Page Index 改善） | 中 | **强（一等设计）** |
| ML 训练采样 | 中 | 中 | **强** |
| 向量检索 | 弱 | 弱 | **强** |

## 4.3 其他格式 · Arrow 与 Avro

### 4.3.1 Apache Arrow · 内存列式格式

Apache Arrow 不是磁盘格式，而是**内存中的列式格式**，目标是消除跨语言 / 跨进程数据移动时的序列化开销 `[wikipedia__apache-arrow]`：

> "Arrow allows for zero-copy reads and fast data access and interchange without serialization overhead between these systems."

Arrow 与 Parquet / ORC 的关系 `[wikipedia__apache-arrow]`：

> "Apache Parquet and Apache ORC are popular examples of on-disk columnar data formats. Arrow is designed as a complement to these formats for processing data in-memory."

典型工作流：Parquet on disk → 反序列化为 Arrow in memory → Spark / Python / Rust 多语言零拷贝共享 → 写回 Parquet。Arrow 是 Lance 的"原生内存格式"——Lance File Format 的列定义"1-1 对应 Apache Arrow 数据类型" `[lancedb__format-file.html §Identifiers and Type Systems]`，所以 Lance → Arrow 转换零拷贝；Parquet → Arrow 需类型映射。

Arrow 的工程价值：

- 列式内存布局 + SIMD 友好；
- 跨语言 C Data Interface / C Stream Interface / Flight RPC；
- 零拷贝跨进程传递，无需序列化；
- Pandas 2.0+ 默认 backend；PyTorch / Ray 多模数据集常用 Arrow 作中介。

Arrow 不是替代 Parquet/ORC/Lance 的，而是**让磁盘格式 → 内存 → 计算**这条链路成本最低。

### 4.3.2 Apache Avro · 行式序列化与元数据底层

Avro 是 Apache 的行式数据序列化系统，主要特点：

- schema 在文件头部声明（JSON），数据按 schema 二进制紧凑编码；
- 用于 RPC / 消息 / 行式存储场景；
- **Iceberg 用 Avro 作 manifest 文件格式**（不是数据文件）`[iceberg-spec-source.md §Overview]`；
- Hudi 用 Avro 作 log 文件底层；
- Kafka 默认 schema registry 通常配 Avro。

为什么 Iceberg manifest 用 Avro 而不是 Parquet？因为 manifest 是"小文件、按行批量读、列式收益低"的元数据文件，Avro 的"schema + 行式"更合适。Avro 1.12 spec 是最新版本（本地 specs/avro 下的 1.12 spec）。

Avro 不在本课程主线展开，但要知道它在 Lakehouse 协议中是"元数据序列化层"的事实标准——任何需要"小、行式、schema 自描述"的场合（manifest、CDC、消息）几乎都选 Avro。

## 4.4 陷阱与边界

**陷阱 1 · Parquet page size 调太大。** 一些团队把 Parquet page size 调到几十 MB，以为"大 page = 顺序读快"。实际上 page 是压缩 / 编码粒度，太大反而单 page 不能并行 decode；且 Page Index 会膨胀。spec 推荐 8KB 是有理由的 `[apache-parquet__format-readme.md §Configurations]`。

**陷阱 2 · Row group 跨 HDFS block。** 旧 Hive 时代"row group 对齐 HDFS block"是性能关键。对象存储没有 block 概念，但"row group 大小 vs 网络 RTT"仍然要权衡——row group 太小会让单文件 metadata 膨胀。

**陷阱 3 · Dictionary 失效但没监控。** 高基数列上 dictionary 自动 fallback 到 Plain，但很多团队不监控这个切换。突然某天列基数突破阈值，压缩比骤降 + scan 变慢，定位半小时。

**陷阱 4 · 加密但 footer 明文。** Parquet Modular Encryption 支持"plaintext footer + 签名"模式让旧 reader 兼容。但这意味着 schema 和统计对所有人可见——敏感列即使加密了，统计仍可能泄露分布。合规场景应选 full footer encryption。

**陷阱 5 · Avro 当数据文件用。** Avro 不适合做湖上分析的事实表——行式 + 无 column 级压缩优化，scan 性能远低于 Parquet。它正确用法是"消息 + 元数据序列化"。

**陷阱 6 · Lance 当 Parquet 替代品。** Lance 不是"更快的 Parquet"——它的优势在随机访问 / ML 采样 / 向量检索。如果一个工作负载是"全表扫描 BI 事实表"，Parquet 仍可能是更优选择（生态成熟、压缩比、向量化 reader 优化更深）。把 Lance 用错场景会让"随机访问优化"的设计反而拖累顺序扫描吞吐。

**陷阱 7 · ORC 加 Iceberg。** Iceberg spec 允许 ORC 作底层，但实操上主流引擎对 Iceberg+ORC 的优化投入远低于 Iceberg+Parquet。除非已有 Hive+ORC 存量，否则新项目 Iceberg 默认走 Parquet。

**边界 · Parquet 不擅长的工作负载。** 极高基数的随机点查、超大变长字段（视频 / 大图）、向量检索——Parquet 都不擅长。这正是 Lance 文件格式存在的根本理由（见 M7）。反之，Lance 不擅长"超大规模 BI 事实表 + 跨引擎标准协议"——Parquet + Iceberg 仍是该场景首选。

## 4.5 参考文献列表

本地来源：
- `specs/parquet/apache-parquet__format-readme.md` §Motivation, §Glossary, §Unit of parallelization, §File format, §Nested Encoding, §Nulls, §Data Pages, §Column chunks, §Configurations
- `specs/parquet/apache-parquet__encodings.md` §Supported Encodings, §PLAIN, §DICTIONARY, §RLE, §BITPACKED
- `specs/parquet/apache-parquet__page-index.md` §Problem Statement, §Goals, §Technical Approach
- `specs/parquet/apache-parquet__bloom-filter.md` §Problem statement, §Goal, §Technical Approach
- `specs/parquet/apache-parquet__encryption.md` §1 Problem Statement, §2 Goals, §3 Technical Approach, §4 Encryption Algorithms
- `specs/orc/apache-orc__spec-v2.html` §Motivation, §File Tail, §Footer, §Stripe Information, §Type Information, §Column Statistics, §Column Encryption, §Compression, §Stripes, §Stripe Footer, §Integer Run Length Encoding version 2
- `specs/lance/lancedb__format-file.html` §Lance File Format, §Design Goals, §No Row Groups, §Random-Access-Friendly Encoding, §Functional Decomposition, §File Structure, §Disk Pages, §Buffer Alignment, §External Buffers, §Column Descriptors, §Offsets & Footer, §Identifiers and Type Systems, §Reading Strategy
- `wikis/wikipedia__apache-parquet.html` §History, §Features, §Compression and encoding, §Cloud Storage and Data Lakes
- `wikis/wikipedia__apache-orc.html` §History
- `wikis/wikipedia__apache-arrow.html` §Interoperability, §Applications, §Comparison to Apache Parquet and ORC
- `specs/avro/apache-avro__specification.html`（Avro 1.12 spec；作为 Iceberg manifest / Hudi log 底层参考）
- `specs/iceberg/apache-iceberg__spec-source.md` §Version 1（Iceberg 底层文件格式选择）

外部参考：
- Apache Parquet Project, *Parquet File Format Spec* + Thrift IDL
- Apache ORC Project, *ORC File v2 Spec*
- Apache Avro Project, *Avro 1.12 Specification*
- Apache Arrow Project, *Columnar Format* + *C Data Interface*
- Lance Format, *Lance File Format Spec*（lance-format/lance 仓库）
- Melnik, Gubarev, Long, et al., *Dremel: Interactive Analysis of Web-Scale Datasets*（Parquet 嵌套编码起源）
<div style="page-break-after: always;"></div>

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

<div style="page-break-after: always;"></div>

# Module 6 · Iceberg v3 深度剖析

> Part III · 表格式层 · 第 2 模块（核心模块）
> 阅读前置：Module 5 湖表格式核心抽象
> 下一篇：Module 7 Lance 深度剖析

## 开篇 Why（约 380 字）

Module 5 抽取了所有湖表格式的共享抽象。本模块把镜头对准 Iceberg v3——**BI / SQL 主线事实上的事实标准**——做一次 14 类元素全解 + 八大新特性落点的深度剖析。为什么是 v3 而不是 v2？

v2（2020 年定型）解决了"行级删除"问题，引入 position / equality delete 与 sequence number。但 v2 在三个方向上力不从心：

1. **删除性能**：position delete 文件多、合并代价高，读放大严重；equality delete 在大表上几乎不可用。
2. **类型表达力**：JSON 半结构化、地理空间、纳秒级时间戳都无法原生表达。
3. **行级寻址**：v2 没有跨 snapshot 稳定的 row id，增量处理 / ML 训练数据洗牌只能靠文件路径 + 偏移近似。

v3（2025-06 spec 正式批准，2025-09 Iceberg 1.10.0 首个稳定版）用 **Binary Deletion Vectors + Row Lineage + 多模类型 + 表级加密**四件大事一次性补齐 [lakehouse-wiki__iceberg §Mechanism 6]。这不是渐进升级，而是把 Iceberg 从"BI 表格式"推向"AI 数据湖的元数据底座"的关键一跃。

本模块对 Iceberg v3 全套元素做一次架构师级别的扫描：14 类元素各居何处、v3 八大新特性落在哪里、一次完整 scan 的 10 步流程如何串起所有元素。

## 主体 How

### 1. 14 类元素全景图

Iceberg v3 的元素分为五层（位置 / 格式 / 引入版本 / 职责）：

```
Catalog层     ┌─ Catalog Pointer (外部, REST/HMS/Glue)
                  ↓ atomic swap
元数据层     ┌─ Table Metadata JSON (v1+, v3 加 next-row-id/encryption-keys)
              ├─ Snapshot (JSON 内嵌, v1+, v3 加 first-row-id/added-rows/key-id)
              ├─ Encryption Keys (metadata 内嵌, v3)
                  ↓
清单层       ┌─ Manifest List (Avro, v2+, v3 加 first_row_id)
              ├─ Data Manifest (Avro, v1+)
              ├─ Delete Manifest (Avro, v2+, 装位置/Equality/DV 引用)
                  ↓
数据层       ┌─ Data File (Parquet/Avro/ORC, v1+)
              ├─ Position Delete File (Avro/Parquet, v2, v3 deprecated)
              ├─ Equality Delete File (Avro/Parquet, v2)
              └─ Deletion Vector (Puffin blob, v3 新增)
                  ↓
侧车层       ┌─ Puffin File (v2+, DV + theta sketch + 未来索引 blob)
              ├─ Table Statistics File (Puffin, v2+)
              └─ Partition Statistics File (Parquet/ORC, v2+, v3 强制删除字段)
```

| # | 元素 | 格式 | 引入 | v3 变化 |
|---|---|---|---|---|
| 1 | Catalog Pointer | 外部 | — | 无 |
| 2 | Table Metadata JSON | JSON | v1 | 加 `next-row-id` / `encryption-keys` |
| 3 | Snapshot | JSON 内嵌 | v1 | 加 `first-row-id` / `added-rows` / `key-id` |
| 4 | Manifest List | Avro | v2 | 加 `first_row_id` |
| 5 | Data Manifest | Avro | v1 | v3 仍用 map 字段（108-110/125/128/137）存统计；`content_stats` 容器是 **v4** 引入，v3 不写 |
| 6 | Delete Manifest | Avro | v2 | 引用 DV（v3）|
| 7 | Data File | Parquet/Avro/ORC | v1 | 加 `first_row_id`（v3）|
| 8 | Position Delete File | Avro/Parquet | v2 | v3 deprecated |
| 9 | Equality Delete File | Avro/Parquet | v2 | 无 |
| 10 | Deletion Vector | Puffin blob | **v3** | 新增 |
| 11 | Puffin File | Puffin | v2 | DV blob 类型 |
| 12 | Table Statistics File | Puffin | v2 | 无 |
| 13 | Partition Statistics File | Parquet/ORC | v2 | v3 强制删除字段 |
| 14 | Encryption Keys | metadata 内嵌 | **v3** | 新增 |

来源：[iceberg-v3-structure-doc §元素清单速查] 与 [iceberg-spec 附录 E]。

### 2. 元素逐层深解

#### 2.1 Catalog Pointer（外部）

Iceberg spec 不规定 catalog，但表必须由 catalog 持有。Catalog 唯一职责是**持有 `metadata_location` 指针并提供 atomic swap** [iceberg-spec §File System Tables / §Metastore Tables]。

为什么指针不在文件本身？因为**文件不可变 + 指针可变**必须分开；多引擎并发需要集中化的 CAS 服务；跨云 / 跨账户要靠 catalog 层屏蔽存储差异 [iceberg-v3-structure-doc §1]。

v3 没改变 catalog 语义，但 REST Catalog spec 1.5+ 引入了 Scan Planning 端点（`POST /v1/.../plan`），把"客户端下载 manifest list 自行裁剪"上移到服务端，为 SaaS 形态湖仓铺路 [lakehouse-wiki__iceberg §Mechanism 9]。

#### 2.2 Table Metadata JSON

每次 commit 重写一份新 JSON（`<V>-<uuid>.metadata.json`），是表的全局状态 [iceberg-spec §Table Metadata]。

v3 完整字段（节选 v3 新增 / 关键）：

| 字段 | 引入 | 职责 |
|---|---|---|
| `format-version` | v1 | 必须 = 3 |
| `table-uuid` | v2 | 表唯一标识，刷新时校验 |
| `location` | v1 | 表 base location（v4 起可选）|
| `last-sequence-number` | v2 | 单调递增 commit 序号 |
| `last-column-id` | v1 | 已分配最大 column id（防演化复用）|
| `schemas` / `current-schema-id` | v2 | 多版本 schema 历史 |
| `partition-specs` / `default-spec-id` / `last-partition-id` | v2 | 多版本 partition spec |
| `sort-orders` / `default-sort-order-id` | v2 | 排序规则 |
| `snapshots` / `current-snapshot-id` | v1 | 快照列表 + 当前 |
| `refs` | v2 | branches / tags（必有 `main`）|
| `statistics` | v2 | Puffin 表统计文件引用 |
| `partition-statistics` | v2 | 分区统计文件引用 |
| **`next-row-id`** | **v3** | 行谱系下一可用 row id |
| **`encryption-keys`** | **v3** | 表级加密密钥表 |

**为什么用 JSON 而不是 Avro / Parquet**：metadata 通常几 KB–几 MB，JSON 解析开销可忽略；可读性便于排查；每次 commit 都重写，不需要列式压缩 [iceberg-v3-structure-doc §2.1]。

**为什么 schemas / partition-specs 是 list 而不是单值**：演化时旧 manifest 还在用旧 schema / spec，必须保留历史；`manifest.spec-id` 反查回 metadata 的 spec 定义 [iceberg-v3-structure-doc §2.2]。

**为什么 `last-column-id` / `last-partition-id` 单独存**：演化的核心是"新字段必须分配新 id，不能复用已删字段 id"，否则旧 data file 的 field-id 会指向新字段，数据错乱 [iceberg-v3-structure-doc §2.3]。

**`next-row-id` 的全局单调性**（v3）：每次 commit 时 `next-row-id += snapshot.added-rows`，即使 snapshot 不在 main 分支也必须更新，保证不同分支分配的 row id 不冲突 [iceberg-spec §Row Lineage / §Snapshot Row IDs]。

#### 2.3 Snapshot

Snapshot 嵌在 `metadata.snapshots[]` 里，不独立存文件 [iceberg-spec §Snapshots]。v3 字段：

| 字段 | 引入 | 职责 |
|---|---|---|
| `snapshot-id` | v1 | 唯一 long |
| `parent-snapshot-id` | v1 | 父快照，构成 DAG |
| `sequence-number` | v2 | 单调递增 commit 序号 |
| `timestamp-ms` | v1 | 创建时间，GC 用 |
| `manifest-list` | v2 | 指向 manifest list 文件 |
| `summary.operation` | v2 | append/replace/overwrite/delete |
| `schema-id` | v1 | 快照时的 schema |
| **`first-row-id`** | **v3** | 快照第一个 row id |
| **`added-rows`** | **v3** | 本次快照新增 row id 数上限 |
| **`key-id`** | **v3** | 引用 `encryption-keys` 中的密钥 |

**OCC + sequence-number 的关系**：writer 乐观假设 base 仍是 V，写 V+1 metadata；如果 V 已被改，swap 失败，writer rebase 到 V' 重写。**但 manifest list 文件已经写了，不必重写**——因为 manifest_list 内 `sequence_number` 是 inherit 字段，重写 manifest_list 时把 V' 的 sequence number 写进去即可 [iceberg-spec §Sequence Numbers]。这是"manifest 写一次，retry 时只重写 manifest_list"的核心优化。

**`first-row-id` / `added-rows`（v3）**：commit 时 `snapshot.first-row-id = table.next-row-id`，retry 时必须重新赋值。`added-rows` 是上限（含被赋予 row id 的 existing rows），用于安全地累加 `next-row-id` [iceberg-spec §Snapshot Row IDs]。

#### 2.4 Manifest List

Manifest List 是 Avro 文件（`<snapshot-id>-<uuid>.avro`），一个 snapshot 一个 [iceberg-spec §Manifest Lists]。

`manifest_file` struct 关键字段：

| Field id | 名称 | 引入 | 职责 |
|---|---|---|---|
| 500 | `manifest_path` / `manifest_length` | v1 | manifest 位置与大小 |
| 502 | `partition_spec_id` | v1 | partition spec |
| 517 | `content` | v2 | 0=data, 1=deletes |
| 515 / 516 | `sequence_number` / `min_sequence_number` | v2 | 序号，delete 规划用 |
| 503 | `added_snapshot_id` | v1 | manifest 加入时的 snapshot |
| 504-506 | `added/existing/deleted_files_count` | v2 | 文件计数 |
| 512-514 | `added/existing/deleted_rows_count` | v2 | 行计数 |
| 507 | `partitions` (field_summary list) | v1 | 分区范围摘要 |
| 519 | `key_metadata` | v2 | 加密 |
| **520** | **`first_row_id`** | **v3** | manifest 级 row id 起点 |

**为什么需要 manifest list 这一层**：直接在 snapshot 里列 manifest 会让 JSON 膨胀；manifest 复用（同一 manifest 出现在多个 snapshot）需要独立文件支持；**manifest list 的 `partitions` 摘要让扫描时不必读 manifest 就能跳过整个 manifest**——这是 spec Goals "O(1) remote calls to plan the files for a scan"的关键 [iceberg-v3-structure-doc §4.1]。

**`first_row_id` 在 manifest list 层（v3）**：继承链 `table.next-row-id → snapshot.first-row-id → manifest_list.first_row_id → data_file.first_row_id → row._row_id`。spec §First Row ID Assignment 原文：

> The first manifest without a `first_row_id` is assigned a value that is greater than or equal to the `first_row_id` of the snapshot. Subsequent manifests without a `first_row_id` are assigned one based on the previous manifest to be assigned a `first_row_id`.

写 manifest 时不知道最终 commit 拿到什么 sequence number 和 row id 范围，留 null 让 manifest list 在 commit 时回填，retry 时只重写 manifest list [iceberg-v3-structure-doc §4.3]。

#### 2.5 Manifest (Data / Delete)

Manifest 是 Avro 文件（`<uuid>-m<N>.avro`），按 partition spec 分组 [iceberg-spec §Manifests]。

**Avro metadata 头**（v2/v3 必填）：`schema` / `schema-id` / `partition-spec` / `partition-spec-id` / `format-version` / `content`（"data" 或 "deletes"）。

**manifest_entry struct**：

| Field id | 名称 | 类型 / 含义 |
|---|---|---|
| 0 | `status` | 0=EXISTING, 1=ADDED, 2=DELETED |
| 1 | `snapshot_id` | 加入/删除的 snapshot（继承）|
| 3 | `sequence_number` | 数据 sequence number（继承）|
| 4 | `file_sequence_number` | 文件 sequence number（继承）|
| 2 | `data_file` | 文件 struct |

**data_file struct**（v3 视角，节选）：

| Field id | 名称 | 引入 | 职责 |
|---|---|---|---|
| 134 | `content` | v2 | 0=DATA, 1=POSITION DELETES, 2=EQUALITY DELETES |
| 100-104 | `file_path` / `file_format` / `partition` / `record_count` / `file_size_in_bytes` | v1 | 基础字段 |
| ~~146~~ | ~~`content_stats`~~ | **v4**（v3 不写） | field-level metrics 容器；v3 仍走下方 map 字段 |
| 108-110 | `column_sizes` / `value_counts` / `null_value_counts` | v1 | **v3 实际使用的列级统计**（map by field-id）|
| 137 | `nan_value_counts` | v2 | **v3 实际使用**的 NaN 计数 |
| 125 / 128 | `lower_bounds` / `upper_bounds` | v1 | **v3 实际使用**的列下/上界 |
| 132 | `split_offsets` | v1 | Parquet row group 偏移 |
| 135 | `equality_ids` | v2 | equality delete 字段 id |
| **142** | **`first_row_id`** | **v3** | 第一个 row 的 _row_id |
| 143 | `referenced_data_file` | v2（v3 起 DV 必填）| DV 引用的 data file |
| 144 / 145 | `content_offset` / `content_size_in_bytes` | v2 | DV blob 在 Puffin 中的位置 |

> **v3 / v4 统计字段边界**（spec §756 原文）："In v3 and earlier, metrics are stored in maps keyed by field id: `value_counts`, `null_value_counts`, `nan_value_counts`, `lower_bounds` and `upper_bounds`. In v4, metrics are stored as typed values in the `content_stats` struct." 本课程聚焦 v3，**v3 表不写 `146 content_stats`**——所有列级统计走 `108-110 / 125 / 128 / 137` 这些 map 字段。`content_stats` 是 v4 字段，本表列出仅供对照，避免读者误以为 v3 表缺统计能力。

**为什么 manifest 是 Avro 而不是 Parquet**：manifest 是行存场景（按文件一行一行记录），Avro 行存更合适；列级统计嵌在 `data_file` struct 里，Avro 嵌套结构表达力强；不需要 Parquet 的列式压缩 [iceberg-v3-structure-doc §5.1]。

**为什么 data manifest 和 delete manifest 分开**：

> A manifest may store either data files or delete files, but not both because manifests that contain delete files are scanned first during job planning. [iceberg-spec §Manifests]

扫描时**先扫描 delete manifest** 才能知道哪些行被删，再扫 data manifest 应用删除。分开让这个顺序自然表达 [iceberg-v3-structure-doc §5.2]。

#### 2.6 Data File (Parquet / Avro / ORC)

实际存数据，由 manifest.data_file.file_path 指向。spec 把格式选择留给 writer，只规定 [iceberg-spec §Writer requirements]：

- 必须支持 Iceberg schema 演化规则（field-id 寻址）
- 必须能写所有列（含与分区元数据重复的列，作为元数据损坏的备份）

实践上 99% 用 Parquet。Parquet 内部布局非 Iceberg spec，但 v3 在 Parquet 层有影响 [iceberg-v3-structure-doc §6.5]：

- **Variant 类型**：Parquet 项目定义 `VariantEncoding.md`，用 binary + metadata 存
- **Geometry / Geography**：序列化为 WKB / WKT，bounds 是包围盒（X, Y, Z, M）
- **Nanosecond timestamp**：INT64 + 逻辑类型 `TIMESTAMP(NANOS, true/false)`
- **Bloom Filter**：本身非 v3 新增，但 v3 的高基数列（如 Variant 路径）让 BF 更有用

**为什么 Iceberg 在 manifest 里冗余存列级统计**：Parquet footer 也有 column chunk stats，但读 footer 需要先 GET 文件；manifest 是 Avro 行存，一次扫描能拿到所有文件的统计——这是实现"O(1) 远程调用规划扫描"目标的关键 [iceberg-v3-structure-doc §6.3]。

#### 2.7 Position Delete File（v3 deprecated）

按 (file_path, pos) 标记删除的行，可选带 row 值 [iceberg-spec §Position Delete Files]。Schema：

| Field id | 名称 | 类型 |
|---|---|---|
| 2147483546 | `file_path` | string |
| 2147483545 | `pos` | long |
| 2147483544 | `row` | struct (可选) |

v2 引入时解决了"不可变 data file 上做行级删除"。**v3 deprecated** 的原因 [iceberg-spec §Position Delete Files]：

> Position delete files are deprecated in v3. Existing position deletes must be written to deletion vectors when updating the position deletes for a data file.

每个 position delete 文件要单独读 + 合并；多个 delete 文件可能针对同一 data file，读时要全部合并。DV 模型更高效，且天然支持"每 data file 至多一个删除视图" [iceberg-v3-structure-doc §7.2]。

注意是 deprecated 不是 removed：旧 position delete 文件仍可读，但新写必须用 DV；升级到 v3 后，更新 position deletes 时必须合并进 DV [iceberg-spec 附录 E]。

#### 2.8 Equality Delete File

按列值标记删除（如 `WHERE id = 5`），适合流式 CDC 场景 [iceberg-spec §Equality Delete Files]。

**`equality_ids` 字段**：明确指定按哪些字段判断行相等，required when `content=2`。

**为什么 equality delete 性能差**：读 data file 时，每行都要查所有 equality delete 文件；必须按 sequence_number 排序应用，旧 delete 不能覆盖新写入；通常配合 sort order + min/max 谓词下推优化 [iceberg-v3-structure-doc §8.3]。

**v3 没废弃 equality delete**：DV 是 position-based，替代不了 equality delete 的"按值删除"语义。流式 CDC 场景仍需要。

#### 2.9 Deletion Vector（v3 新增）

DV 是 Puffin 文件内的 `deletion-vector-v1` blob，一个 data file 一个 DV，Roaring Bitmap 编码删除的行位置 [iceberg-spec §Deletion Vectors]。

**为什么 DV 比位置删除文件高效** [iceberg-v3-structure-doc §9.1]：

- 位图按位查找 O(1)，不必扫整个 delete 文件
- 每 data file 至多 1 个 DV，合并开销低
- DV 是不可变的，可缓存

**Roaring Bitmap 算法** [iceberg-spec §Deletion Vectors]：

> Deletion vectors support positive 64-bit positions, but are optimized for cases where most positions fit in 32 bits by using a collection of 32-bit Roaring bitmaps. 64-bit positions are divided into a 32-bit "key" using the most significant 4 bytes and a 32-bit "sub-position" using the least significant 4 bytes.

机制：

- 64-bit position 拆高 32 位（key）+ 低 32 位（sub-position）
- 每个 key 维护一个 32-bit Roaring bitmap
- 查询：用 key 找 bitmap，再查 sub-position 是否在 bitmap 内

Roaring bitmap 自身把 32-bit 空间分成 2^16 个 chunk，每个 chunk 按稠密 / 稀疏自适应选 array 或 bitmap——小批量删除既省内存又快。

**DV 在 Puffin 文件里的序列化** [iceberg-spec §Deletion Vectors / puffin-spec §deletion-vector-v1]：

```
[4 字节 big-endian] combined length (vector + magic)
[4 字节] magic: D1 D3 39 64
[变长] Roaring bitmap portable 序列化
  - 8 字节 LE: 32-bit Roaring bitmaps 数量
  - 每个 bitmap: 4 字节 LE key + 32-bit Roaring bitmap 通用布局
[4 字节 big-endian] CRC-32 (magic + vector)
```

注意大端 / 小端混用：length 和 CRC 用大端（兼容 Delta DV），Roaring 内部用小端。

**manifest 引用 DV** [iceberg-spec §Data File Fields]：

- `referenced_data_file`（必填）：DV 作用的 data file 路径
- `content_offset`：DV blob 在 Puffin 文件的偏移
- `content_size_in_bytes`：blob 长度

这三个字段必须精确匹配 Puffin footer 里的 blob metadata。

**一致性约束** [iceberg-spec §Deletion Vectors]：

> At most one deletion vector is allowed per data file in a snapshot. If a DV is written for a data file, it must replace all previously written position delete files so that when a DV is present, readers can safely ignore matching position delete files.

设计目的是让 reader 简化：看到 DV 就忽略 position delete，不必合并。

#### 2.10 Puffin File（侧车容器）

Puffin 是 Iceberg 的"任意 blob"容器 [puffin-spec]。

**文件结构**：

```
Magic | Blob₁ | Blob₂ | ... | Blobₙ | Footer
```

- **Magic**：`0x50 0x46 0x41 0x31`（"PFA1"，Puffin Fratercula arctica v1）
- **Blob**：字节流，类型由 footer 解释
- **Footer**：`Magic | FooterPayload(JSON) | FooterPayloadSize(4B LE) | Flags(4B) | Magic`
  - Flags bit 0：FooterPayload 是否压缩（LZ4 frame）

**FileMetadata**：`blobs`（BlobMetadata 列表）+ `properties`（如 `created-by`）。

**BlobMetadata**：`type` / `fields` / `snapshot-id` / `sequence-number` / `offset` / `length` / `compression-codec` / `properties`。

**已定义 blob 类型** [puffin-spec §Blob types]：

| 类型 | 用途 |
|---|---|
| `apache-datasketches-theta-v1` | NDV 估计（Theta sketch） |
| `deletion-vector-v1` | 删除向量（v3 DV） |
| (社区推进) `bloom-filter` / `hnsw` / `ivf-pq` | 索引 blob |

**为什么需要 Puffin** [iceberg-v3-structure-doc §10.1]：Iceberg manifest 是 Avro 列存，适合元数据，不适合装任意二进制；索引和统计有自己的格式（Roaring bitmap / DataSketches / HNSW 图），硬塞进 manifest 不优雅；把"索引 / 统计"作为独立文件，让 manifest 只存引用。

**snapshot-id / sequence-number 写 -1 的设计** [puffin-spec §deletion-vector-v1]：

> Snapshot ID and sequence number are not known at the time the Puffin file is created. `snapshot-id` and `sequence-number` must be set to -1 in blob metadata for Puffin v1.

写 Puffin 时 commit 还没成功，snapshot-id 未知。让 Puffin 文件本身不依赖 commit 状态，commit 成功后由 table metadata 的 `statistics` 字段补全 snapshot 关联。

**三种引用路径** [iceberg-v3-structure-doc §10.4]：

| 谁引用 Puffin | 字段 | 用途 |
|---|---|---|
| `metadata.statistics[]` | `statistics-path` + `blob-metadata` | 表统计文件（整文件级）|
| `metadata.partition-statistics[]` | `statistics-path` | 分区统计（其实是 Parquet，不是 Puffin）|
| `delete manifest` 的 `data_file` | `content_offset` / `content_size_in_bytes` | DV（blob 级）|

#### 2.11 Table Statistics File

Puffin 文件，由 `metadata.statistics[]` 引用 [iceberg-spec §Table Statistics]。主要是 NDV 估计，用于 cost-based optimization。

| 字段 | 类型 | 职责 |
|---|---|---|
| `snapshot-id` | long | 关联的 snapshot |
| `statistics-path` | string | Puffin 文件路径 |
| `file-size-in-bytes` | long | 文件大小 |
| `file-footer-size-in-bytes` | long | footer 大小（便于直接读 footer）|
| `key-metadata` | binary | 加密 metadata |
| `blob-metadata` | list | 每个统计 blob 的元数据 |

**为什么统计文件可选** [iceberg-spec §Table Statistics]：

> Statistics are informational. A reader can choose to ignore statistics information. Statistics support is not required to read the table correctly.

统计是优化信息，不影响正确性。reader 可以忽略，只是查询计划可能次优。

#### 2.12 Partition Statistics File

Parquet 或 ORC 文件，由 `metadata.partition-statistics[]` 引用 [iceberg-spec §Partition Statistics]。每个分区一行的统计，加速分区级裁剪。

v3 Schema（节选）：

| Field id | 名称 | 引入 | 职责 |
|---|---|---|---|
| 1 | `partition` | v1 | 分区值 tuple |
| 2 | `spec_id` | v1 | 分区 spec |
| 3-5 | `data_record_count` / `data_file_count` / `total_data_file_size_in_bytes` | v1 | 数据统计 |
| 6 / 7 | `position_delete_record_count` / `position_delete_file_count` | v2（v3 必填）| 位置删除统计（含 DV）|
| **13** | **`dv_count`** | **v3** | DV 数量 |
| 8 / 9 | `equality_delete_record_count` / `equality_delete_file_count` | v2（v3 必填）| equality 删除统计 |
| 10 | `total_record_count` | v2 | 应用删除后的精确行数（有 eq delete 时为 NULL）|

**为什么用 Parquet 而不是 Puffin** [iceberg-v3-structure-doc §12.1]：分区统计是结构化行存（每分区一行），Parquet 列存压缩好；不需要 Puffin 的"任意 blob"灵活性。

**`total_record_count` 的语义** [iceberg-spec §Partition Statistics]：

> Calculating `total_record_count` for a table with equality deletes or v2 position delete files requires reading data. In such cases, implementations may omit this field and must write `NULL`.

equality delete 的语义是"按值删"，不知道删了多少行，必须扫数据才能算精确行数。所以这种情况留 NULL，不能撒谎。

#### 2.13 Encryption Keys（v3 新增）

metadata.encryption-keys[] 列出所有密钥 [iceberg-spec §Encryption Keys]：

| 字段 | 类型 | 职责 |
|---|---|---|
| `key-id` | string | 密钥 id |
| `encrypted-key-metadata` | string | Base64 编码，由 KMS 包装 |
| `encrypted-by-id` | string（可选）| 包装此密钥的密钥 id |
| `properties` | map | 附加元数据 |

引用方：`snapshot.key-id` / `data_file.key_metadata` / `manifest_list.key_metadata`。包装格式由 KMS provider 决定 [iceberg-v3-structure-doc §13.7]。

#### 2.14 View（简介）

Iceberg View Spec 1.0（2023）把 View 从"每个引擎自己的概念"变成跨引擎共享对象 [lakehouse-wiki__iceberg §Mechanism 7]。View metadata JSON 含多 dialect representation（Spark / Trino / Flink SQL）、版本历史、独立 schema 演化。本模块不展开，留到 Module 11 Catalog 层详述。

### 3. v3 八大新特性落点

| # | 特性 | 落点元素 | spec 来源 |
|---|---|---|---|
| 1 | Binary Deletion Vectors | Puffin `deletion-vector-v1` blob + delete manifest 的 `referenced_data_file` / `content_offset` / `content_size_in_bytes` | §Deletion Vectors |
| 2 | Row Lineage | `table.next-row-id` → `snapshot.first-row-id` → `manifest_list.first_row_id` → `data_file.first_row_id` → `row._row_id` / `_last_updated_sequence_number` | §Row Lineage |
| 3 | Variant Type | schema 类型 + Parquet `VariantEncoding.md` + manifest bounds 用 normalized JSON path | §Schemas and Data Types |
| 4 | Geometry / Geography | schema 类型 + WKB 序列化 + bounds 是 XYZM 包围盒 | §Schemas / Appendix G |
| 5 | Nanosecond Timestamp | `timestamp_ns` / `timestamptz_ns` + Parquet `TIMESTAMP_NANOS` | §Primitive Types |
| 6 | Default Values | schema 字段 `initial-default` / `write-default` | §Default values |
| 7 | Multi-arg Partition Transforms | partition field `source-ids`（list）替代 `source-id` | §Partitioning / Appendix C |
| 8 | Table Encryption Keys | `metadata.encryption-keys` + `snapshot.key-id` | §Encryption Keys |

#### 3.1 Binary Deletion Vectors

DV 用 Roaring Bitmap 编码删除位置，存为 Puffin blob。核心约束：**每 data file 在一个 snapshot 内至多 1 个 DV**。如果新 commit 要再删该 data file 的行，必须读出旧 DV 合并新位置，写一个新 DV 替换。这让 reader 简化：看到 DV 就忽略 position delete，不必合并多个删除文件 [iceberg-spec §Deletion Vectors]。

#### 3.2 Row Lineage

完整继承链：`table.next-row-id → snapshot.first-row-id → manifest_list.first_row_id → data_file.first_row_id → row._row_id` [iceberg-spec §Row Lineage / §First Row ID Inheritance]。

**为什么需要继承**：commit 时 sequence number 和 row id 范围都未确定，写 manifest / data file 时这些字段写 null，让 manifest list 在 commit 时回填，retry 时只重写 manifest list。

**`_row_id` 语义**：表生命周期内每个 row 有唯一 long id。新行加表时分配，跨 snapshot 稳定。改行（copy-on-write 重写）时 `_row_id` 复制到新数据文件。

**`_last_updated_sequence_number` 语义**：行上次被修改的 commit 序号。新行加表时为 null，读时用 data file 的 sequence number 回填；改行时设为 null 让 commit sequence number 替换。

**Row Lineage 不覆盖 equality delete 更新** [iceberg-spec §Row Lineage]：

> Row lineage does not track lineage for rows updated via Equality Deletes, because engines using equality deletes avoid reading existing data before writing changes and can't provide the original row ID for the new rows.

equality delete 的更新被视为"删旧行 + 加新行"，新行分配新 row id——这是 equality delete 与 DV 在血缘语义上的不对称。

#### 3.3 Variant Type

来源 Parquet 项目 `VariantEncoding.md`，类似 JSON 但支持更多原子类型（date / timestamp / binary / decimal）。跨行 schema 不必一致 [iceberg-spec §Semi-structured Types]。

Variant bounds 用 normalized JSON path 表达 [iceberg-spec §Bounds for Variant]：

- `$` —— variant 根
- `$['event_type']` —— 对象的 event_type 字段
- `$['location']['latitude']` —— 嵌套字段
- `$['tags']` —— 数组

bounds 必须对每字段准确，混合类型字段（如 int + string 同存）不能写 bounds。

#### 3.4 Geometry / Geography

- `geometry(C)`：CRS 参数，边插值总为 linear/planar（Cartesian）
- `geography(C, A)`：CRS + 边插值算法（默认 `spherical`）
- 默认 CRS `OGC:CRS84`（WGS84 经纬度）
- 不允许内联 PROJJSON，用 `projjson:<property-name>` 引用表属性 [iceberg-spec §CRS]
- bounds 序列化为 X / Y / Z(可选) / M(可选) 包围盒
- geography 的 xmin 可大于 xmax（跨日界线情形）[iceberg-spec §Bounds for Geometry and Geography]

#### 3.5 Nanosecond Timestamp

`timestamp_ns` / `timestamptz_ns`。精度纳秒（v2 最低微秒）。用于高频交易、科学数据。Parquet INT64 + 逻辑类型 `TIMESTAMP(NANOS, true/false)` [iceberg-spec §Primitive Types / Appendix A]。

#### 3.6 Default Values

- `initial-default`：加列时设，给"加列前写入的行"用，模拟 SQL default 行为而不重写数据
- `write-default`：加列后写入时如未提供该字段值则用此默认
- 必填列加列时，两个 default 都必须设非 null；否则 writer 必须 fail
- `unknown` / `variant` / `geometry` / `geography` 类型的 default 必须 null [iceberg-spec §Default values]

#### 3.7 Multi-arg Partition Transforms

v2 仅单参数 transform（`bucket[N]` / `truncate[W]` / `year` / `month` / `day` / `hour` / `identity`）。v3 支持 `source-ids`（list）替代 `source-id`，允许多参数 transform。spec 没列举具体多参数 transform，留给实现扩展 [iceberg-spec Appendix C / E]。

#### 3.8 Table Encryption Keys

`metadata.encryption-keys[]` 列出所有密钥。`encrypted-by-id` 形成密钥包装链（key wrapping chain）。真正的密钥通过 `snapshot.key-id` / `data_file.key_metadata` / `manifest_list.key_metadata` 引用。包装格式由 KMS provider 决定 [iceberg-spec §Encryption Keys]。

### 4. 完整 Scan 路径 10 步

把所有元素串成一个完整的扫描流程 [iceberg-v3-structure-doc §16]：

```
1. 引擎向 Catalog 查询表的 metadata_location
   ↓
2. 读取 v<N>.metadata.json
   - 校验 format-version / table-uuid
   - 取 current-snapshot-id（或 refs.<branch>.snapshot-id）
   - 加载 schemas / partition-specs / sort-orders
   ↓
3. 在 snapshots[] 找到目标 snapshot
   - 取 manifest-list 路径
   - (v3) 取 first-row-id / added-rows（如需行谱系）
   - (v3) 取 key-id → encryption-keys 解密密钥
   ↓
4. 读取 manifest list (Avro)
   - 对每个 manifest_file:
     - 用 partitions[].lower_bound/upper_bound 裁剪
     - 用 added/existing/deleted_files_count 估算代价
   - 选出需要扫描的 manifest 子集
   ↓
5. 读取选中的 manifest (Avro)
   - (delete manifest 优先)
   - 对每个 manifest_entry.data_file:
     - 用 lower_bounds/upper_bounds 裁剪 (v3 走 125/128 map 字段)
     - 用 value_counts/null_value_counts/nan_value_counts 估算 (v3 走 108-110/137)
     - (v4 才有 content_stats; v3 不写)
   ↓
6. 可选: 读取 statistics 文件 (Puffin)
   - 取 NDV 估计, 用于 cost-based optimization
   ↓
7. 可选: 读取 partition-statistics 文件 (Parquet)
   - 按分区裁剪
   - (v3) 用 dv_count / position_delete_record_count 估算有效行数
   ↓
8. 读取选中的 data files (Parquet)
   - GET file_path
   - 读 Parquet footer (含 column chunk stats, page index, bloom_filter_offset)
   - 按 split_offsets 并行扫描 row group
   - 谓词下推到 page 级
   - (可选) 用 Bloom Filter 过滤高基数列等值
   ↓
9. 应用删除
   - 对每个 data file, 查 delete manifest 中的删除条目:
     - (v3 优先) DV: 用 referenced_data_file + content_offset 读 Puffin blob
       - 解 Roaring bitmap, 跳过被删 position
     - equality delete file: 按列值匹配, 按 sequence_number 排序应用
     - (legacy) position delete file: 按 (file_path, pos) 删除
   ↓
10. 输出
    - (v3) 如需行谱系, 给每行附加 _row_id = data_file.first_row_id + _pos
      - _last_updated_sequence_number = data_file 的 sequence_number (或继承值)
```

**前 7 步都在 metadata 层裁剪**，真正读数据只在第 8 步，而且只读经过层层裁剪后剩下的 data file——这是 Iceberg "O(1) 远程调用规划扫描"目标的物质体现 [iceberg-v3-structure-doc §16]。

### 5. 关键不变量

理解完所有元素后，用不变量串起来 [iceberg-v3-structure-doc §15]：

1. **文件不可变**：所有 metadata.json / manifest list / manifest / data file / Puffin 写后不变，直至 GC 删除。改 = 写新文件 + 改 metadata 指针。
2. **原子提交**：metadata.json 指针的 atomic swap 是 Iceberg 唯一的"可变操作"。
3. **OCC + 序号继承**：`sequence_number` 在 manifest_entry / data_file 内可 null，commit 时由 manifest_list 回填。这让 commit retry 不必重写 manifest，只重写 manifest_list。
4. **Snapshot 隔离**：reader 加载 metadata 后用当时的 `current-snapshot-id`，不受后续 commit 影响。
5. **Manifest 复用**：慢变数据不重写 manifest，只在 manifest_list 层组合新 snapshot。小批量写入（fast append）高效。
6. **Field-id 寻址**：schema 演化靠 field-id，不靠列名。加 / 删 / 改名都不破旧 data file 的可读性。
7. **v3 行谱系继承**：`first_row_id` 在 manifest_list / data_file 层都可 null，commit 时按继承链回填。`next-row-id` 全局单调，跨分支不冲突。
8. **DV 唯一性**：每 data file 在一个 snapshot 内至多 1 个 DV。DV 出现时，旧 position delete 可安全忽略。

## 陷阱与边界（约 500 字）

1. **v2 / v3 长期共存（2025-2027）**。新项目可上 v3（Spark 4.0+ + Iceberg 1.10.0+），但混合引擎环境必须确认所有 reader 都升级——**老 reader 读 v3 表会直接失败**（无法识别 `next-row-id` / DV / 新类型）[lakehouse-wiki__iceberg §Mechanism 6]。

2. **DV 的合并代价**。每 data file 至多 1 个 DV 是 reader 简化的基础，但 writer 要承担合并代价：高频小批量删除场景，每次 commit 都要读出旧 DV 合并新位置再写新 DV。如果删除密度高，DV 写入会变成热点。生产实践：定期 `rewrite_position_deletes` + `rewrite_data_files` 把 DV 物化进新数据文件。

3. **Row Lineage 不覆盖 equality delete**。如果用 equality delete 做 upsert，新行分配新 row id，血缘丢失。需要稳定 row id 的 ML 场景必须用 DV 路径（COW 或 position-based MOR），不能用 equality delete [iceberg-spec §Row Lineage]。

4. **Position Delete 不是 removed 是 deprecated**。v3 表里旧 position delete 文件仍合法可读，但新写必须用 DV。跨多数据文件的位置删除文件要保留在 metadata 直到所有删除都被 DV 替换——这会让 metadata 暂时膨胀 [iceberg-spec 附录 E]。

5. **`next-row-id` 跨分支必须更新**。即使 snapshot 不在 main 分支（如 dev branch），commit 也要更新 `next-row-id`，否则不同分支分配的 row id 会冲突。这是工程实现容易遗漏的点 [iceberg-spec §Snapshot Row IDs]。

6. **Variant bounds 的混合类型陷阱**。如果一个 Variant 字段同时存 int 和 string（如 measurement 字段有 `0` 和 `"n/a"`），spec 禁止写 bounds——但实现如果误写，reader 会得到错误的"definitely no"判断。Variant 列设计要避免混合类型在同一 JSON path 下 [iceberg-spec §Bounds for Variant]。

7. **Geography 的跨日界线 bounds**。geography 的 xmin 可大于 xmax（跨日界线情形），reader 必须用 "x >= xmin OR x <= xmax" 而非简单的 range scan，否则会漏数据 [iceberg-spec §Bounds for Geometry and Geography]。

8. **Encryption Keys 的包装链**。`encrypted-by-id` 形成密钥包装链，但 spec 不规定包装算法（由 KMS provider 决定）。跨引擎读加密表时，所有引擎必须接同一个 KMS——这是 v3 加密落地的最大工程障碍。

9. **Multi-arg Partition Transforms 是扩展点不是新功能**。spec 只规定 `source-ids` 字段格式，没规定具体多参数 transform。如果某引擎写了 `truncate(width, length)` 这类自定义 transform，其他引擎读到会忽略——这会让分区裁剪在不同引擎间不一致 [iceberg-spec Appendix E]。

10. **Puffin 的 snapshot-id 写 -1 的设计**。Puffin blob 内 `snapshot-id` 和 `sequence-number` 必须是 -1，真实关联靠 table metadata 的 `statistics` 字段补全。reader 不能从 Puffin 文件本身判断它属于哪个 snapshot——这是 Puffin 设计的"文件层与 commit 层解耦"，但也是排查"孤立 Puffin 文件"时的痛点 [puffin-spec §deletion-vector-v1]。

11. **`content_stats` 是 v4 字段，不是 v3**。本模块定位 v3 深度剖析，但部分 spec 文档与社区资料把 `146 content_stats` 与 v3 并列讨论容易误导。**spec §756 原文明确**："In v3 and earlier, metrics are stored in maps keyed by field id (`value_counts`/`null_value_counts`/`nan_value_counts`/`lower_bounds`/`upper_bounds`)。In v4, metrics are stored as typed values in the `content_stats` struct." 即：v3 表的列级统计走 `108-110 / 125 / 128 / 137` 这些 map 字段，**v3 表不写 `146 content_stats`**。看到 manifest 里有 `content_stats` 字段，说明该表已升级到 v4；v3 reader 读 v4 manifest 时应将该字段忽略。这是 v3→v4 演进期最容易混淆的协议边界。

## 参考文献（约 200 字）

本地一级来源：

- [iceberg-spec](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__spec-source.md) 全文 2133 行，重点 §Goals / §Overview / §Optimistic Concurrency / §Sequence Numbers / §Schemas and Data Types / §Default values / §Schema Evolution / §Partitioning / §Partition Evolution / §Manifests / §Manifest Lists / §Sequence Number Inheritance / §First Row ID Inheritance / §Snapshots / §Snapshot Row IDs / §Scan Planning / §Snapshot References / §Table Metadata / §Table Statistics / §Partition Statistics / §Encryption Keys / §Commit Conflict Resolution / §Delete Formats / §Deletion Vectors / §Position Delete Files / §Equality Delete Files / 附录 E
- [puffin-spec](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__puffin-spec-source.md) 全文
- [iceberg-v3-structure-doc](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/diagrams/iceberg-v3-structure-doc.md) 1169 行（前一轮生成）
- [lakehouse-wiki__iceberg](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__iceberg.md) §Mechanism 6 / 9 / 11

<div style="page-break-after: always;"></div>

# Module 7 · Lance 深度剖析

> Part III · 表格式层 · 第 3 模块
> 阅读前置：Module 6 Iceberg v3 深度剖析
> 下一篇：Module 8 横向对比与选型决策

## 开篇 Why（约 400 字）

Module 6 写完 Iceberg v3，是不是已经够用了？对 BI / SQL 场景是的，对 AI / ML 场景不是。Lance 把自己定位为 "Open Lakehouse Format for Multimodal AI" [lance__readme]，它要回答 Iceberg / Parquet 回答不好的三类问题：

1. **ML 训练数据洗牌**：训练时按 row_id 随机采样，Parquet 的 row group + page 结构让每次随机读都要拉一个 row group（数十 MB），100 倍放大的 IO 成本 [lance__readme §Benchmarks]。
2. **向量检索的跳跃访问**：ANN 图算法（HNSW / IVF-PQ）每次取一个邻居向量算距离，每次一行；如果底层是 Parquet，每次一行意味着读一个 page，每次几十 KB——单次查询延迟就从亚毫秒变成数十毫秒。
3. **多模数据同表存放 + 独立索引**：图像 / 视频 / 音频 / 文本 / 嵌入同表，每类数据有自己的索引（向量索引、FTS、scalar）；Parquet 把索引塞进 footer，跨文件无法统一管理，而 Iceberg 把索引当成 Puffin blob（仍是社区推进中）。

Lance 的设计哲学是**三层解耦**：File Format（页布局 + 编码）、Table Format（fragments + manifest + 数据演化）、Index Formats（向量 / 标量 / FTS / 系统四类一等公民索引）[lancedb__format-overview]。每一层都可以独立演化，文件层不绑定表语义，表语义不绑定索引算法。

本模块按这三层展开，最后回到三大设计动机——为什么这三件事让 Lance 在 AI 场景里不可替代。

## 主体 How

### 1. 三层架构总览

```
┌─────────────────────────────────────────────────────┐
│  Catalog / Namespace Client                         │  ← Directory / REST / 第三方
└────────────────────────┬────────────────────────────┘
                         │
   ┌─────────────────────┴──────────────────────────┐
   │  Table Format                                   │
   │  ┌──────────────────────────────────────────┐   │
   │  │ Manifest (immutable, per version)        │   │
   │  │  └→ Fragments[]                          │   │
   │  │       └→ DataFile(s) (列子集)            │   │
   │  │       └→ DeletionFile (可选)             │   │
   │  │  └→ Schema (field-id 寻址)               │   │
   │  │  └→ Indices[] (first-class 引用)         │   │
   │  └──────────────────────────────────────────┘   │
   └─────────────────────┬──────────────────────────┘
                         │
   ┌─────────────────────┴──────────────────────────┐
   │  File Format                                    │
   │  ┌──────────────────────────────────────────┐   │
   │  │ Disk Pages (per-column, ~8MB 默认)       │   │
   │  │ Column Descriptors (encoding)            │   │
   │  │ Global Buffers (auxiliary)               │   │
   │  │ Footer (offsets & metadata)              │   │
   │  └──────────────────────────────────────────┘   │
   └─────────────────────┬──────────────────────────┘
                         │
   ┌─────────────────────┴──────────────────────────┐
   │  Index Formats (first-class)                    │
   │  ┌────────────┬──────────┬──────┬───────────┐  │
   │  │ Scalar     │ Vector   │ FTS  │ System    │  │
   │  │ (BTree/BF) │ (IVF-PQ/ │      │ (label    │  │
   │  │            │  HNSW)   │      │  list等)  │  │
   │  └────────────┴──────────┴──────┴───────────┘  │
   └─────────────────────────────────────────────────┘
```

来源：[lancedb__format-overview] 与 [lancedb__format-table]。

### 2. File Format · 文件物理层（详见 M4 §4.2.3）

> 本节只列要点与上层接口，Lance 文件格式的完整物理规范（设计目标、Disk Pages、No Row Groups、Random-Access-Friendly Encoding、Column Descriptors、Offsets & Footer、Reading Strategy、类型系统）见 **M4 §4.2.3**。

Lance 文件格式三个根本性差异 `[lancedb__format-file §Design Goals]`：

| 目标 | Lance 做法 | Parquet 做法 | 收益 |
|---|---|---|---|
| No Row Groups | 每列独立 page，列间解耦 | row group 把所有列绑在一起 | 列数变化不影响 IO 单元 |
| Random-Access-Friendly | page 设计让"连续 row range"用可预测少量 IO 取回 | row group + page 内顺序扫 | ML 训练 / 向量检索按 row_id 跳跃读 |
| Functional Decomposition | 文件层不装统计与索引 | footer 装 bloom filter / page index | 统计与索引可独立演化 |

要点速记（详见 M4 §4.2.3）：

- **Disk Page = 8MB**（Parquet 是 8KB），cloud storage GET 吞吐甜点；
- **无 row group**——page 内可 partial read，scan 可在任意 row 边界切分；
- **Column Descriptors** 在文件尾，每列独立 Protobuf 消息，只读所需列元数据；
- **Offsets & Footer**——1-2 IOPS 读元数据；table manifest 存 metadata size 时可单 IOP；
- **Arrow-native**——列定义 1-1 对应 Apache Arrow 类型，Lance → Arrow 零拷贝；
- **Functional Decomposition**——文件层不塞 Bloom Filter / 统计，独立 Index Format 文件。

**为何 Lance 文件层这样设计**——上层（Table Format + Index Format）依赖这些物理基础：

- Table Format 的 **Fragment × DataFile 二维存储**（§3.2）依赖"无 row group + 列独立 page"——加列 = 给 fragment 挂新 data file，零数据重写；
- Table Format 的 **Stable Row IDs + Row Lineage**（§3.6）依赖"page 内按 row_id 排序 + absolute offset 寻址"——按 row_id 跳跃访问是 Lance 的核心读路径；
- Index Format 的 **Vector Index / Scalar Index 独立文件**（§4）依赖"文件层不装索引"——索引可独立演化、独立 compaction、独立版本化。

### 3. Table Format：Fragments + Manifest + Two-Dimensional Storage

#### 3.1 Manifest：一个 version 的不可变快照

> A manifest describes a single version of the dataset. [lancedb__format-table §Manifest]

Lance 表 = "versioned collections of fragments, data files, deletion files, and indices"。每个 version 由一个 manifest 描述，manifest 不可变，commit = 写新 manifest + 更新 manifest 指针（与 Iceberg metadata.json 思路一致）。

Lance 支持 MVCC、ACID、time travel、tags、branches [lancedb__format-table §Overview] [lance__readme §Zero-copy versioning]。

#### 3.2 Two-Dimensional Storage：Fragment × DataFile

> The Lance table format stores data in two dimensions: rows are grouped into fragments, and each fragment can contain multiple data files that each contribute a subset of columns. [lancedb__format-overview §Table Format]

这是 Lance 与 Iceberg / Delta 最大的物理结构差异：

| 维度 | 含义 | 演化含义 |
|---|---|---|
| Fragment（行切片）| 一组 row 的 horizontal partition | 行演化：增删行 = 加新 fragment |
| DataFile（列切片）| 一个 fragment 内某些列的数据 | 列演化：加列 / backfill = 加新 data file 到所有 fragment |

Iceberg 的 fragment 等价物是"data file"（一个文件 = 一些行 + 所有列），加列必须重写或留 null；Lance 的 fragment 可以装多个 data file，每个 data file 装一组列——**加列 = 给每个 fragment 挂一个新 data file**，零数据重写。

#### 3.3 Data Evolution：零拷贝列演化

> This fragment design enables a new concept called data evolution, which means efficient schema evolution (add column, update column, drop column) with backfill. [lancedb__format-table §Data Evolution]

规则 [lancedb__format-table §Data Evolution]：

- 每个 data file 含一组互不重叠的 field id
- 如果某列没有对应 data file，读时整列返回 null
- field id 可被替换为 -2（tombstone value）：旧 data file 把字段 id 改 -2 表示忽略旧数据，新 data file 附加到 fragment

**典型场景：特征工程回填**

ML 团队对一张 10 亿行表加一个新特征列 `embedding_v2`。Parquet/Iceberg 路径：要么全表重写（10 小时），要么新列在旧文件里读 null（要等到 expire + rewrite 才能物化）。Lance 路径：

```
Fragment 1
  ├─ data_file_a (列: id, ts, image)
  └─ data_file_a_v2 (列: embedding_v2)  ← 新挂的，只含部分行的特征
Fragment 2
  ├─ data_file_b (列: id, ts, image)
  └─ data_file_b_v2 (列: embedding_v2)
...
```

读取时 Lance 把 data_file_a 和 data_file_a_v2 按 row_id 对齐合并，没回填的行 embedding_v2 返回 null。**完全无重写**。这是 ML 特征工程的 killer feature [lance__readme §Data evolution]。

#### 3.4 Deletion Files：两种格式

> Deletion files (a.k.a. deletion vectors) track deleted rows without rewriting data files. Deletion files support two storage formats. [lancedb__format-table §Deletion Files]

| 格式 | 扩展名 | 适用 |
|---|---|---|
| Arrow IPC | `.arrow` | 稀疏删除，flat Int32Array of deleted row offsets |
| Roaring Bitmap | `.bin` | 稠密删除，压缩 bitmap |

> Deletions can be materialized by rewriting data files with deleted rows removed. [lancedb__format-table §Deletion Files]

设计哲学与 Iceberg v3 DV 一致：删除不重写数据文件，但可定期物化（rewrite）。

#### 3.5 Unenforced Primary Key

> Lance supports defining an unenforced primary key through field metadata. [lancedb__format-table §Unenforced Primary Key]

通过 Arrow field metadata 标记主键（`lance-schema:unenforced-primary-key: true`），Lance 不强制唯一性，但用它做 upsert / 索引键。复合主键用 position 字段排序。

#### 3.6 Stable Row IDs 与 Row Lineage

> Row Lineage: Row address, Stable row ID, row version tracking, and change data feed. [lancedb__format-table §Row Lineage]

Lance 的 stable_row_id + next_row_id 与 Iceberg v3 的 next-row-id 思路一致：跨 version 稳定的 row id 用于增量处理 / ML 训练数据洗牌。注意 Lance 把它放在 "Related Specifications" 的独立 spec，作为一等公民。

### 4. Index Formats：四类一等公民索引

> Indices are first-class table objects. Lance tables define how indices are discovered, versioned, and coordinated transactionally, while the index formats themselves remain decoupled from both the file encoding and the table manifest structure. [lancedb__format-overview §Index Formats]

这是 Lance 与 Iceberg 最大的设计哲学差异。Iceberg 的索引是 "Puffin blob"（社区推进中），DV 是 Puffin blob 的特例；Lance 把索引当**表级一等公民**，manifest 直接持有索引引用，索引的事务化由表格式管理。

#### 4.1 四类索引

| 类型 | 用途 | 算法 |
|---|---|---|
| **Scalar Index** | 标量列上的等值 / 范围查询 | BTree、Bloom Filter（SBBF，与 Parquet 同算法）|
| **Vector Index** | 向量相似度搜索（ANN） | IVF-PQ、HNSW、DiskANN |
| **FTS Index** | 全文搜索 | BM25、倒排索引 |
| **System Index** | 元数据 / 标签检索 | label list 等 |

向量索引的算法选型不在本模块展开（见 Module 10），这里只讲它们在 Lance 体系里的"一等公民"地位。

#### 4.2 一等公民的具体含义

| 维度 | Parquet footer BF | Iceberg Puffin blob | Lance first-class index |
|---|---|---|---|
| 事务化 | 无（per-file）| 表级事务化（v3 DV 已落地，向量 / BF 是社区推进）| 表级事务化 |
| 跨文件统一管理 | 不支持 | 支持（Puffin 独立文件）| 支持 |
| 增量重建 | 不支持 | 重写 blob | 支持（rebuild_zones）|
| 与 row_id 联动 | 无 | 弱 | 强 |
| 查询规划集成 | footer 引用 | manifest 引用 | manifest 引用 + plan 端点 |

#### 4.3 与 Puffin blob 视角对比

Iceberg v3 的 DV（Puffin `deletion-vector-v1` blob）走的是 "侧车容器"路径——Puffin 是任意 blob 容器，DV 是其中一种 blob，未来向量索引也可以是 Puffin blob（社区推进中）。Lance 走的是"索引即表对象"路径——manifest 直接持有索引引用，索引有独立版本与事务化。

两种路径的工程权衡：

- **Puffin 路径**：通用容器，扩展点开放，但每个新索引类型都要走 spec 流程
- **Lance 路径**：索引一等公民，集成度高，但绑定 Lance 表格式

### 5. Catalog 与 Namespace Client

> Lance provides storage-native and service-oriented catalog options. The Directory Catalog supports zero-infrastructure deployments directly on object stores, while the REST Catalog standardizes enterprise-facing APIs and can act as an external manifest store. [lancedb__format-overview §Catalog Specs]

| Catalog 类型 | 场景 |
|---|---|
| Directory Catalog | 零基础设施，直接在对象存储上 commit |
| REST Catalog | 企业场景，外部 manifest store |
| 第三方 catalog（Polaris / Unity / Gravitino）| 通过 Namespace Client 接入 |

Namespace Client Spec 提供"统一接口"，引擎可切换 catalog 实现而不改代码 [lancedb__format-overview §Namespace Client Spec]。

### 6. 三大设计动机深解

回到开篇 Why 的三个动机，逐一展开：

#### 6.1 动机 1：ML 训练按 row_id 洗牌 → Parquet 随机读成本高

ML 训练的随机梯度下降需要按 batch 采样，batch 内 row 来自全表随机位置。Parquet 的物理结构 [apache-parquet__format-readme]：

- Row group 是 IO 单元（典型 128MB）
- Page 是解码单元（典型 1MB）
- 行内顺序编码

随机取 1 行 = 取 1 个 page = 1MB IO（其中只用了 1 行 = 几十字节）。**IO 放大 ~10000 倍**。

Lance 的解法：

- 8MB disk page 但**可分割读**：page 内二分定位 row_id，只读所需字节
- absolute offset 寻址：不必顺序读
- ML 训练工具（Ray / PyTorch DataLoader）可直接按 row_id 采样

实测 [lance__readme §Benchmarks]：

> For batched random access, Lance is 100x better than both parquet and raw files.

#### 6.2 动机 2：向量检索按 ANN 图跳跃访问 → 每次一行

ANN 算法（HNSW / IVF-PQ）的核心是"图跳跃"：从入口点出发，每步访问一个邻居向量算距离，直到收敛。一次 top-10 查询可能跳跃 100-1000 次，每次取一个向量。

如果底层是 Parquet，每次取一个向量 = 取一个 page = 1MB IO × 1000 次 = 1GB IO。**单次查询从亚毫秒变成秒级**。

Lance 的解法：

- 向量列独立分页（No Row Groups）
- 向量页内按 row_id 排序，二分定位
- 配合 IVF-PQ / HNSW 索引（first-class），索引返回候选 row_id 列表，Lance 文件层按 row_id 高效取回

实测 [lance__readme §Vector search]：

> For 100 randomly sampled query vectors, we get <1ms average response time (on a 2023 m2 MacBook Air)

#### 6.3 动机 3：多模数据同表存放 + 独立索引

多模 AI 数据形态：

| 列 | 类型 | 索引需求 |
|---|---|---|
| id | int64 | scalar index（BTree）|
| image_url | string | scalar index（Bloom）|
| image_embedding | vector<float, 512> | vector index（HNSW）|
| caption | string | FTS index（BM25）|
| tags | list<string> | scalar / label index |
| created_at | timestamp | scalar index（BTree）|

Parquet + Iceberg 路径的痛点：

- 不同索引类型分散在不同系统：Pinecone（向量）/ Elasticsearch（FTS）/ Postgres（标量）
- 同步成本高：每更新一次表，所有外部索引都要刷新
- 跨模查询（"找 caption 含 'cat' 且 embedding 相似 X 的图")要跨三个系统 join

Lance 的解法：

- 同表存所有模态（图像 / 视频 / 音频 / 文本 / 嵌入）
- 四类索引都是 manifest 一等公民，事务化协调
- 跨模查询在引擎层一次完成，无需跨系统 [lance__readme §Expressive hybrid search]：

> Combine vector similarity search, full-text search (BM25), and SQL analytics on the same dataset with accelerated secondary indices.

### 7. Lance vs Iceberg v3：表层相似，底层互补

| 维度 | Iceberg v3 | Lance |
|---|---|---|
| 主线场景 | BI / SQL | ML / 向量 / 多模 |
| 文件格式 | Parquet / Avro / ORC（不规定）| Lance 自定义页布局 |
| 表物理结构 | 一文件 = 一些行 + 所有列 | fragment × data file 二维 |
| 加列演化 | metadata 加 field-id，旧行读 null / default | 零拷贝挂新 data file（data evolution）|
| 行级删除 | DV（Puffin Roaring bitmap）| DeletionFile（Arrow IPC / Roaring）|
| 行谱系 | next-row-id + first_row_id 继承链 | stable_row_id + next_row_id 独立 spec |
| 索引地位 | Puffin blob（DV 已落地，向量 / BF 社区推进）| first-class（scalar / vector / FTS / system）|
| 元数据格式 | JSON（metadata.json）| Manifest（protobuf）|
| 生态 | Spark / Flink / Trino / Snowflake 等广泛 | Pandas / DuckDB / Polars / Ray / Spark |
| 成熟度 | 大厂生产多年，spec v3 已定型 | AI 场景成熟，BI 场景仍在追赶 |

两者不是替代关系——**互补**。同一家公司可以 Iceberg 做 BI 主线，Lance 做 ML 主线，通过 UniForm 或 Arrow 流转。

## 陷阱与边界（约 450 字）

1. **Lance 不是 Parquet 替代品**。Lance 在 ML / 向量场景胜出，但纯 SQL 扫描场景 Parquet 的列存压缩与谓词下推仍是最优；Lance 的扫描性能与 Parquet 相当 [lance__readme §Benchmarks]，但生态工具（Spark / Flink / Trino）的成熟度不如 Parquet。BI 主线别为了"用 Lance"而上 Lance。

2. **Data Evolution 的"零拷贝"有代价**。加列后查询要把 fragment 内多个 data file 按 row_id 对齐合并，读路径变复杂；如果 fragment 内 data file 数量过多（多次加列），查询规划代价上升。生产实践：定期 `lance.optimize` 物化新列到主 data file。

3. **Stable Row ID 的维护成本**。Lance 的 stable_row_id + next_row_id 与 Iceberg v3 一样要求全局单调，commit 时更新 next_row_id。跨 catalog 实例（如多区域部署）共享同一表时，next_row_id 协调要靠 catalog 串行化——这是 Directory Catalog（无 CAS）的痛点，REST Catalog 才能可靠支持。

4. **向量索引不是免费的**。IVF-PQ / HNSW 索引构建代价高（全表扫 + 训练 + 图构建），增量更新（rebuild_zones）只覆盖新数据，老数据索引不变。如果向量列频繁更新，索引会逐渐"漂移"，召回率下降——定期全量重建是必须的维护动作。

5. **No Row Groups 不总是优势**。如果查询是"全表扫所有列"，row group 的"横向切片 + 全列打包"反而更高效（一次 IO 拿所有列）。Lance 的"列独立分页"在全表 scan 时要多 IO 几次拿不同列。这是 Lance 在 BI 场景仍追不上 Parquet 的根本原因。

6. **多模同表的存储成本**。把图像 / 视频二进制 blob 直接存 Lance 表里会让表非常大；如果只是引用（image_url），则失去" locality"——跨存储读图。Lance 推荐用 blob 字段 + lazy loading [lance__readme §Native multimodal data support]，但这要求引擎支持 lazy 字段访问，老引擎（如 Hive）会全量读。

7. **Lance spec 仍在演化**。文件格式版本 2.0、2.1、5.0 的迁移说明表明非兼容变化存在 [lancedb__format-table §Data Files]。生产环境要锁版本，避免 reader 升级后读不了旧表。

8. **Catalog 生态弱于 Iceberg**。Lance 的 Directory Catalog 适合单团队快速上手，但企业级多团队治理（RBAC / audit / lineage）仍要靠第三方 catalog（Polaris / Unity / Gravitino）。Namespace Client 抽象层让切换可行，但实际接入仍有工程量。

9. **与 Iceberg 互操作不完美**。Lance 不能直接读 Iceberg 表，反之亦然。跨格式流转要靠 Arrow IPC 或 UniForm（Iceberg 转 Lance 需要重写数据）。这是 Lance 进入 Iceberg 主导的企业数据栈的最大障碍。

## 参考文献（约 180 字）

本地一级来源：

- [lancedb__format-overview](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-overview.html) §Architecture Overview / §Design Themes
- [lancedb__format-file](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-file.html) §Design Goals / §Disk Pages / §No Row Groups / §Random-Access-Friendly Encoding / §Buffer Alignment / §External Buffers / §Reading Strategy
- [lancedb__format-table](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-table.html) §Overview / §Design Goals / §Manifest / §Fragments / §Data Evolution / §Data Files / §Deletion Files / §Unenforced Primary Key / §Related Specifications
- [lance__readme](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/lance/lance__readme.md) §Why Lance for AI/ML / §Benchmarks / §Quick Start

延伸阅读（后续模块）：

- Module 10 Lance 索引族与独立向量 DB（HNSW / IVF-PQ / DiskANN / Milvus / pgvector）
- Module 12 Lake + Vector 三范式融合（Puffin blob vs Lance first-class vs 独立向量 DB）

<div style="page-break-after: always;"></div>

# Module 8 · 横向对比与选型决策

> Part III · 表格式层 · 第 4 模块
> 阅读前置：Module 5-7 湖表格式核心 / Iceberg v3 / Lance
> 下一篇：Module 9 Iceberg 索引与统计生态

## 开篇 Why（约 350 字）

Module 5-7 把每个表格式的内部机制讲透了。本模块换一个视角——**横比**：把 Delta / Hudi / Paimon / Iceberg / Lance 五大格式放在一起，对照"删除模型 / COW vs MOR / 元数据布局 / 索引地位 / 演化语义"五个维度，给出选型决策树。

为什么要横比？因为现实里没有"最好的表格式"，只有"最适合某条业务主线的表格式"。一家公司里 BI 主线（Spark + Trino + Snowflake）、流式主线（Flink + CDC + 实时仪表盘）、多模主线（向量检索 + RAG + ML 训练）共存，每条主线对应一个最优解，混用反而是常态。

本模块的选型框架基于一个核心判断：**表格式不是孤立技术选择，而是业务主线 + 引擎生态 + 团队成熟度的三元函数**。决策树要回答的不是"用哪个"，而是"哪条主线用哪个 + 怎么共存"。

## 主体 How

### 1. 五大格式总览

| 格式 | 起源 / 主导 | 主线场景 | 元数据布局 | 删除模型 | 索引地位 |
|---|---|---|---|---|---|
| **Delta** | Databricks（2017）| BI / SQL / Databricks 生态 | _delta_log JSON + checkpoint Parquet | DV（Roaring bitmap）| 表 features 中的 append-only/ deletionVector 等 |
| **Hudi** | Uber（2016）→ Apache | 流式 CDC / 增量处理 | .hoodie timeline（LSM tree）| COW / MOR（base + log file）| record index / bloom / secondary / expression |
| **Paimon** | Flink 社区（2022）→ Apache | 流式 / Flink 主线 | snapshot JSON + manifest Avro | DV + changelog 文件 | table index + file index 双层 |
| **Iceberg** | Netflix（2017）→ Apache | BI / SQL / 跨引擎 | metadata.json + manifest list + manifest | DV（v3）/ position（v2 deprecated）/ equality | Puffin blob（DV + theta sketch）|
| **Lance** | LanceDB（2023）| ML / 向量 / 多模 | manifest（protobuf）+ fragment × data file | DeletionFile（Arrow IPC / Roaring）| first-class（scalar / vector / FTS / system）|

来源：[delta-io__protocol §Overview]、[apache-hudi__tech-specs-1point0 §Overview / §Timeline / §Indexes]、[apache-paimon__spec-snapshot / §spec-manifest]、[iceberg-spec §Overview / §Deletion Vectors]、[lancedb__format-overview / format-table]。

### 2. COW vs MOR：写入与读取的根本权衡

COW（Copy-On-Write）与 MOR（Merge-On-Read）是所有表格式都要回答的"更新策略"问题 [apache-hudi__table-types §Table & Query Types]。

| 维度 | COW | MOR |
|---|---|---|
| 写入代价 | 高（更新一行要重写整个文件）| 低（追加到 log / DV）|
| 读取代价 | 低（直接读 base file）| 高（读时合并 base + log / 应用 DV）|
| 写放大 | 高 | 低 |
| 读放大 | 1.0 | >1.0 |
| 适用场景 | 读多写少 / 批 ETL | 写多读少 / 流式 / 频繁更新 |
| 数据新鲜度 | 低（commit 周期长）| 高（commit 频繁）|

来源：[apache-hudi__table-types §Comparison]。

#### 2.1 Hudi 的二元选择

Hudi 1.0 显式区分 COW 和 MOR 两种表类型 [apache-hudi__table-types]：

- **COW**：每次 update 产生新 base file 版本，read-optimized query 直接读最新 base。适合"读多写少 + 慢变"——批 ETL、数据仓库 on lake、参考表。
- **MOR**：update 写入 log file，定期 compaction 合并到 base；snapshot query 读时合并，read-optimized query 只读 base。适合"高频更新 + 近实时"——CDC、流式摄入、混合批 + 流。

#### 2.2 Iceberg / Delta / Paimon / Lance 的统一视角

Iceberg / Delta / Paimon / Lance 不显式区分 COW / MOR，但通过 `write.delete.mode` / `write.update.mode` / `write.merge.mode` 配置在两种语义间切换 [lakehouse-wiki__iceberg §TBLPROPERTIES]：

| 配置 | 行为 | 等价 |
|---|---|---|
| `copy-on-write` | 更新重写数据文件 | Hudi COW |
| `merge-on-read` | 更新写 DV / equality delete，读时合并 | Hudi MOR |

Iceberg v3 引入 DV 后，MOR 的读放大问题大幅缓解——DV 位图查找 O(1)，比 position delete 文件高效得多（见 Module 6 §2.9）。

#### 2.3 决策矩阵

| 业务模式 | 推荐 | 理由 |
|---|---|---|
| 批 ETL / 几小时一次 commit | COW（任意格式）| 写放大不是问题，读最优 |
| CDC 流式 / 分钟级 commit | MOR + DV（Iceberg v3 / Delta / Paimon）| 写最优，读放大可控 |
| 极高频更新（秒级）| Hudi MOR / Paimon | Iceberg / Delta 在秒级 commit 下 CAS 冲突频繁 |
| ML 训练数据（不更新）| Lance / Iceberg append | 不需要删除，append 路径最优 |

### 3. Position Delete vs Equality Delete vs Deletion Vector

三种删除模型的对比是表格式选型的"显微镜"——它直接决定高频更新场景的读写性能。

| 模型 | 格式 | 存储形式 | 应用代价 | 适用 |
|---|---|---|---|---|
| Position Delete File | Iceberg v2（v3 deprecated）| Avro/Parquet，按 (file_path, pos) | 读时合并多个 delete 文件 | GDPR 精准删除几行 |
| Equality Delete File | Iceberg v2 / Hudi | Avro/Parquet，按列值 | 读时嵌套循环匹配 | 流式 CDC（不知位置）|
| Deletion Vector | Iceberg v3 / Delta / Paimon / Lance | Roaring bitmap（Puffin / .bin / Arrow IPC）| O(1) 位图查找 | 通用删除 |
| Log File（base + log）| Hudi MOR | Avro/Parquet/HFile block | 读时 merge base + log | Hudi 原生流式 |

来源：[iceberg-spec §Position Delete Files / §Equality Delete Files / §Deletion Vectors]、[delta-io__protocol §Deletion Vectors]、[apache-hudi__tech-specs-1point0 §Log Format]、[lancedb__format-table §Deletion Files]。

#### 3.1 为什么 DV 在三大格式（Iceberg / Delta / Paimon）统一胜出

- **位图查找 O(1)**：position delete 文件多时要全扫合并；DV 一次 bitmap contains 查询完成。
- **每 data file 至多 1 个 DV**：reader 看到 DV 就忽略 position delete，逻辑简化 [iceberg-spec §Deletion Vectors]。
- **Roaring Bitmap 通用**：稀疏 / 稠密自适应压缩，对小批量删除既省空间又快。
- **跨格式协议兼容**：Delta DV 用大端 length + CRC（兼容 Iceberg Puffin `deletion-vector-v1`）[puffin-spec §deletion-vector-v1]：

  > Big endian values were chosen for compatibility with existing deletion vectors in Delta tables.

#### 3.2 Hudi 的 base + log 模型为什么不同

Hudi MOR 的"log file"不是单纯的删除文件，而是**完整的 record 增量**——含 update 后的新值、delete 标记、CDC block [apache-hudi__tech-specs-1point0 §Log Format]：

| Block 类型 | Id | 内容 |
|---|---|---|
| Command Block | 1 | 命令 reader |
| Delete Block | 2 | 删除标记 |
| Corrupted Block | 3 | 损坏（仅读时生成）|
| Avro Block | 4 | Avro 序列化的 record |
| HFile Block | 5 | HFile 格式 record |
| Parquet Block | 6 | Parquet 格式 record |
| CDC Block | 7 | before/after image |

这让 Hudi 的 MOR 不仅是删除模型，而是**完整的增量更新模型**——base + log 合并后是最新状态。代价是 compaction 复杂，但流式场景的灵活性最高。

#### 3.3 Equality Delete 仍存在的理由

DV 是 position-based，必须知道删除位置。流式 CDC 场景下，"删除 id=5 这条"只知道值不知位置——必须用 equality delete（按值匹配）。

Iceberg v3 没废弃 equality delete，但 Row Lineage 不覆盖 equality delete 更新 [iceberg-spec §Row Lineage]：

> Row lineage does not track lineage for rows updated via Equality Deletes, because engines using equality deletes avoid reading existing data before writing changes and can't provide the original row ID for the new rows.

工程实践：高频 CDC 用 equality delete，定期 compaction 把 equality delete 物化成 DV 或重写数据文件。

### 4. 元数据布局对比

五大格式的元数据布局差异决定了"百万文件级表"的规划性能。

| 格式 | 表元数据 | 快照清单 | 数据清单 | 列级统计位置 |
|---|---|---|---|---|
| **Iceberg** | metadata.json（每 commit 重写）| manifest list（Avro）| manifest（Avro，按 spec 分）| manifest 内嵌 |
| **Delta** | _delta_log/NNN.json + checkpoint Parquet | 直接在 commit log 的 add/remove action | 文件直接在 log | Per-file stats 在 log，stats 文件可选 |
| **Paimon** | snapshot JSON（连续编号）| manifest list（Avro）| manifest（Avro，data + index 分）| SimpleStats 嵌入 manifest |
| **Hudi 1.0** | .hoodie timeline（LSM tree）| FileGroup + FileSlice 概念 | base file + log file | metadata 表的 column_stats partition |
| **Lance** | manifest（protobuf，per version）| manifest 内 Fragments[] | fragment 内 DataFile(s) | 索引（first-class）+ 文件 footer |

来源：[iceberg-spec §Table Metadata / §Manifests]、[delta-io__protocol §Delta Log Entries / §Checkpoints]、[apache-paimon__spec-snapshot / §spec-manifest]、[apache-hudi__tech-specs-1point0 §Timeline / §Metadata]、[lancedb__format-table §Manifest / §Fragments]。

#### 4.1 三层 vs 两层

- **Iceberg / Paimon**：三层（metadata → manifest list → manifest → data file）。manifest list 的分区摘要让扫描时跳过整个 manifest——O(1) 远程调用规划扫描。
- **Delta**：两层（_delta_log + checkpoint → 直接列文件 add/remove）。简单但大表的 commit log 膨胀快，checkpoint 是必需。
- **Hudi**：FileGroup / FileSlice 是逻辑概念，物理上是 base + log + timeline。timeline 是 LSM tree，append 多时需要 archival。
- **Lance**：两层（manifest → fragment → data file）。manifest 内嵌 fragments + indices，无独立 manifest list 层。

#### 4.2 commit 协议

| 格式 | commit 机制 |
|---|---|
| Iceberg | Catalog CAS（HMS / REST / 对象存储 conditional PUT）|
| Delta | _delta_log 文件名竞争（version NNN.json，谁先写谁赢）+ catalog-managed 时由 catalog 串行化 |
| Paimon | snapshot 文件连续编号，写下一个 snapshot 文件成功即 commit |
| Hudi | timeline LSM tree + table service 独占锁 |
| Lance | Directory Catalog 用对象存储 conditional PUT；REST Catalog 由外部串行化 |

来源：[iceberg-spec §File System Tables / §Metastore Tables]、[delta-io__protocol §Commit Protocol / §Catalog-managed tables]、[apache-paimon__spec-snapshot]、[apache-hudi__tech-specs-1point0 §Writer Expectations]、[lancedb__format-overview §Catalog Specs]。

### 5. 索引地位对比

| 格式 | 索引位置 | 已落地索引类型 | 增量维护 |
|---|---|---|---|
| **Iceberg** | Puffin blob（表 metadata 引用）| DV（v3）/ theta sketch NDV / bloom（社区推进）/ 向量（社区推进）| 重写 blob |
| **Delta** | 表 features + Liquid Clustering / Z-Order | clustered table / deletionVector / variant shredding | 重写 clustered files |
| **Hudi** | .hoodie/metadata 内（HFile 格式）| record index / bloom / secondary / expression / partition stats | HFile 增量更新 |
| **Paimon** | table index + file index 双层 | Primary Key index / partition / bucket / 自定义 | 双层独立演化 |
| **Lance** | first-class（manifest 持有引用）| Scalar / Vector / FTS / System | rebuild_zones 增量 |

来源：[puffin-spec §Blob types]、[delta-io__protocol §Table Features / §Clustered Table]、[apache-hudi__tech-specs-1point0 §Indexes]、[apache-paimon__spec-manifest §Index Manifest]、[lancedb__format-overview §Index Formats]。

#### 5.1 索引一等公民 vs 侧车容器

- **Lance**：索引是 manifest 一等公民，事务化协调，独立版本。
- **Hudi**：索引在 metadata 表内（HFile），也是表级一等公民。
- **Iceberg**：Puffin blob 是"侧车容器"，DV 已落地，其他索引类型（bloom / 向量）仍是社区推进。
- **Delta / Paimon**：介于两者之间——Delta 的 clustered table / Paimon 的 table index 是表级特性，但向量索引不在 spec 内。

#### 5.2 向量索引的归属之争

向量索引（HNSW / IVF-PQ / DiskANN）在湖表格式里的归属是 2025-2026 的热点争论：

| 路径 | 代表 | 状态（2026-Q2） |
|---|---|---|
| Puffin blob（侧车）| Iceberg 社区推进 | spec 未纳入，XTable / lakehouse-wiki 范式 A 落点 |
| first-class 表对象 | Lance | 已落地，VectorIndex 是 manifest 一等公民 |
| 独立向量 DB | Milvus / pgvector / Pinecone | 生产成熟，与湖表通过 ETL 同步 |

来源：[lakehouse-wiki__lake-plus-vector]。Module 12 会展开"湖 + 向量三范式"详谈。

### 6. 演化语义对比

| 演化类型 | Iceberg | Delta | Paimon | Hudi | Lance |
|---|---|---|---|---|---|
| Add column | field-id，0 重写 | column mapping | field-id | field-id | data evolution（零拷贝挂 data file）|
| Drop column | metadata 标记 | metadata 标记 | metadata 标记 | metadata 标记 | field id 改 -2 tombstone |
| Rename column | 改名不改 id | column mapping id/name | 改名 | 改名 | 改名 |
| Widen type | 有限 promotion | 有限 promotion | 有限 promotion | 有限 promotion | 有限 promotion |
| Partition evolution | 隐藏分区 + 多 spec 共存 | Hive-style（不演化）| 隐藏分区 + 多 spec | Hive-style（部分）| 无分区概念（fragment 替代）|
| Schema branches | 共享（不能分支独立演化）| 共享 | 共享 | 共享 | 共享 |

来源：[iceberg-spec §Schema Evolution / §Partition Evolution]、[delta-io__protocol §Column Mapping]、[apache-paimon__spec-schema]、[apache-hudi__schema-evolution]、[lancedb__format-table §Data Evolution]。

Lance 的 **data evolution**（零拷贝挂新 data file）是独有的——其他格式加列后旧行读 null 或 default，Lance 可以渐进回填而不重写。这是 ML 特征工程的关键差异点。

### 7. 选型决策树

```
                           ┌─ 业务主线是？ ─┐
                           │              │
              ┌────────────┘              └────────────┐
              ▼                                         ▼
       BI / SQL 主线                            ML / 向量 / 多模主线
              │                                         │
              │                                         │
       ┌──────┴──────┐                                  ▼
       │             │                            Lance（首选）
   Databricks    非 Databricks                         │
   生态为主      生态                                     │
       │             │                                     │
       ▼             ▼                                     ▼
    Delta       ┌─────┴──────┐                    跨引擎 BI 兼容？
                │            │                          │
            跨引擎       Flink 主线                     │
            重要           为主                          │
                │            │                     ┌────┴────┐
                ▼            ▼                     ▼         ▼
             Iceberg    Paimon / Hudi         是          否
                                                              │
                                                              ▼
                                                       Lance +
                                                       Iceberg 共存
                                                       （Arrow 流转）

    流式 CDC 主线 → Hudi MOR / Paimon / Iceberg v3 MOR
    （按引擎生态选，Iceberg 跨引擎最广，Hudi 流式最成熟，Paimon Flink 原生）
```

#### 7.1 三主线决策

| 主线 | 首选 | 次选 | 不要选 |
|---|---|---|---|
| **BI 主线**（Spark + Trino + Snowflake 跨引擎）| Iceberg v3 | Delta（Databricks 内） / Paimon | Hudi（COW 也可，但跨引擎弱）|
| **流式主线**（Flink + CDC + 实时仪表盘）| Paimon / Hudi MOR | Iceberg v3 MOR + DV | Delta（流式支持弱于 Paimon/Hudi）|
| **多模主线**（向量检索 + RAG + ML 训练）| Lance | Iceberg v3 + 独立向量 DB | Hudi / Paimon（向量索引不成熟）|

#### 7.2 决策因子

1. **引擎生态**：团队主力引擎是 Spark / Flink / Trino / DuckDB 中的哪个？格式与引擎的兼容度优先于格式本身的"理论最优"。
2. **更新频率**：批 ETL（小时级）/ 流式（分钟级）/ 极高频（秒级）决定 COW vs MOR 选择。
3. **跨引擎需求**：要被 Spark + Trino + Flink 同时读写吗？是 → Iceberg / Delta；否 → 可考虑 Paimon / Lance / Hudi。
4. **Catalog 成熟度**：HMS / REST / Glue / Unity / Polaris 选哪个？格式与 catalog 的兼容性。
5. **AI 负载比重**：>30% 是 ML / 向量场景吗？是 → 必须考虑 Lance 或 Iceberg + 独立向量 DB；否 → BI 主线为主。

### 8. 共存策略

现实里多格式共存是常态：

- **Iceberg + Lance**：BI 主线 Iceberg，ML 主线 Lance，通过 Arrow IPC 流转。Lance 可读 Iceberg metadata（部分实现），但数据流转仍要重写。
- **Delta + Iceberg（UniForm）**：Delta 写入时自动生成 Iceberg metadata，Iceberg 引擎可读 [delta-io__uniform]。这是 Databricks 生态与开源生态的桥梁。
- **Paimon + Iceberg**：Paimon 的 Iceberg Metadata 兼容特性，让 Paimon 表可被 Iceberg 引擎读 [apache-paimon__spec-overview §Migration §Iceberg Metadata]。
- **Hudi + 其他**：Hudi 1.0 的 timeline 与其他格式不互通，跨格式流转要靠重写或 Flink CDC。

来源：[delta-io__uniform]、[apache-paimon__spec-overview]。

### 9. XTable / 跨格式转换

Apache XTable（原 OneTable）是 2023 起的跨格式互操作项目，目标是用一份物理数据生成 Delta / Hudi / Iceberg 三套元数据，让三种格式的引擎都能读。截至 2026-Q2 仍在校验阶段，生产采用有限。本模块不展开，留到 Module 11 Catalog 层详述。

## 陷阱与边界（约 450 字）

1. **没有"统一最优"的格式**。看到任何"X 格式比 Y 格式好 N 倍"的论断都要警惕——这种比较通常基于某个特定 workload（如纯 scan 或纯随机读），不是你的真实业务。选型必须基于自己的查询模式做 PoC，不要相信 vendor benchmark。

2. **COW 不是落后**。MOR 在高频更新场景胜出，但 COW 在读多写少的批 ETL 里仍是最优——读放大 1.0，无合并代价。看到 MOR 就觉得"更先进"是常见误区。

3. **DV 不是免费午餐**。DV 让 MOR 读放大可控，但 writer 要承担合并代价——每 data file 至多 1 个 DV 意味着每次 commit 都要读出旧 DV 合并新位置。高频小批量删除场景，DV 写入会变热点。

4. **跨格式互操作不完美**。UniForm / Paimon Iceberg metadata / XTable 都是"单向读"——A 格式生成 B 格式 metadata 让 B 引擎读，但反向写回不保证一致。生产环境跨格式流转要明确"谁是 source of truth"。

5. **Hudi 1.0 与 0.x 不兼容**。Hudi 1.0 重写了 timeline（LSM tree）和 metadata 表结构，0.x 表升级到 1.0 需要 migration。生产环境升级前必须做兼容性测试 [apache-hudi__tech-specs-1point0]。

6. **Iceberg v3 的引擎支持参差**。spec 2025-06 定型，但引擎支持滞后——Spark 4.0+ 最完整，Trino / Flink / DuckDB 仍在追赶。生产采用 v3 前必须确认所有 reader 都升级到支持 v3 的版本 [lakehouse-wiki__iceberg §Mechanism 6]。

7. **Lance 不适合所有场景**。Lance 在 ML / 向量场景胜出，但纯 SQL scan 场景 Parquet 仍是最优；Lance 的生态工具成熟度不如 Parquet / Iceberg，BI 主线别为了"用 Lance"而上 Lance。

8. **Paimon 的 Flink 绑定**。Paimon 在 Flink 主线最成熟，但跨引擎（Spark / Trino）支持不如 Iceberg。如果团队主力不是 Flink，选 Paimon 要慎重。

9. **Catalog 选择比格式选择更长期**。格式可以共存（多份 metadata），但 catalog 是单一治理点——选了 Unity 就难换 Polaris。Catalog 选型要看 5 年，格式选型看 3 年。

10. **业务主线会变**。今天的 BI 主线明天可能加上 ML，今天的流式主线明天可能加上向量检索。选型要预留演化空间——Iceberg + 独立向量 DB / Lance 共存路径，比单押一个格式更稳健。

## 参考文献（约 200 字）

本地一级来源：

- [delta-io__protocol](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/delta/delta-io__protocol.md) §Overview / §Delta Table Specification / §File Types / §Actions / §Deletion Vectors / §Table Features / §Column Mapping / §Clustered Table / §Iceberg Compatibility
- [delta-io__uniform](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/delta/delta-io__uniform.html)
- [apache-hudi__tech-specs-1point0](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__tech-specs-1point0.html) §Overview / §Storage Layout / §Timeline / §Table Types / §Data Files / §Log Format / §Indexes
- [apache-hudi__table-types](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__table-types.html) §Copy On Write / §Merge On Read / §Comparison
- [apache-hudi__timeline](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__timeline.html)
- [apache-hudi__file-layouts](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__file-layouts.html)
- [apache-paimon__spec-overview](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-overview.html)
- [apache-paimon__spec-snapshot](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-snapshot.html)
- [apache-paimon__spec-manifest](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-manifest.html)
- [apache-paimon__spec-file-format](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-file-format.html)
- [iceberg-spec](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__spec-source.md) §Deletion Vectors / §Position Delete Files / §Equality Delete Files / §Table Metadata
- [puffin-spec](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__puffin-spec-source.md)
- [lancedb__format-overview](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-overview.html)
- [lancedb__format-table](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-table.html) §Deletion Files / §Data Evolution
- [lakehouse-wiki__iceberg](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__iceberg.md) §Pitfalls / §TBLPROPERTIES

<div style="page-break-after: always;"></div>

# Module 9 · Iceberg 索引与统计生态

> Part IV 索引与统计层 · 第 1 讲
> 来源：[puffin-spec §1-§5] · [iceberg-spec-source §Partition Statistics / Table Statistics] · [parquet-bloom-filter §全] · [iceberg-v3-structure-doc §14]

## Why · 为什么 Iceberg 需要一套独立的索引与统计生态

Iceberg v1/v2 的"索引"主要是 Manifest 里的 `min/max`、`row_count`、`value_counts`——这些是"行级统计"，挂在文件粒度。它能解决"分区剪裁"+"文件剪裁"，但解决不了三类问题：

1. **高基数列等值查询**：`WHERE user_id = 1234567`——min/max 范围太宽，dictionary 太大，writer 经常不写。需要 Bloom Filter。
2. **NDV 估计**：成本优化器想知道 `cardinality(group by col)` 是多少，manifest 只给 file 级 `value_counts`，不能跨文件去重。需要 Theta Sketch。
3. **DV 行级删除**：position delete 跨 manifest 难以追踪，v3 用 Deletion Vector 把"哪些 row 被删"压缩进 bitmap，需要 Puffin blob 承载。

Parquet 自身的 Bloom Filter 解决 #1（文件内），Iceberg 的 Puffin 生态解决 #2、#3（表级），v3 新增的 Table Statistics / Partition Statistics File 把统计从"manifest 嵌入"升级为"独立文件 + 标准化 schema"。这一层构成了 lakehouse 的"统计与索引平面"——本讲把这套生态拆开看清楚。

## How · 算法、文件布局、blob 类型

### 1. Puffin 文件格式：侧车容器

Puffin 是 Iceberg 设计的"任意 blob 容器"，专门装"放不进 manifest 的索引与统计"。文件结构（[puffin-spec §File structure]）：

```
┌────────┬───────┬───────┬─────┬────────┬─────────────────────┐
│ Magic  │ Blob₁ │ Blob₂ │ ... │ Blobₙ  │ Footer              │
│ 4 bytes│       │       │     │        │ FooterPayload │Size │
│P F A 1 │       │       │     │        │ (JSON, 可 LZ4)      │
└────────┴───────┴───────┴─────┴────────┴─────────────────────┘
                                                       ↑ Flags + Magic (双 magic)
```

- **Magic** = `0x50 0x46 0x41 0x31`，ASCII "PFA1"，全称 *Puffin Fratercula arctica* v1（北极海鹦的拉丁学名）。
- **FooterPayload**：UTF-8 JSON，可选 LZ4 压缩。包含 `FileMetadata`（`blobs[]` + `properties`）。
- **FooterPayloadSize**：4 字节小端整数（压缩后的长度）。
- **Flags**：1 bit 标志 FooterPayload 是否压缩，其余 reserved。
- **Footer 双 Magic**：尾部再写一次 Magic，让 reader 从末尾反向定位 footer（参考 Parquet 设计）。

`BlobMetadata` 字段（[puffin-spec §BlobMetadata]）：

| 字段 | 类型 | 含义 |
|---|---|---|
| `type` | string | blob 类型（见 §2） |
| `fields` | list<int> | 该 blob 对应的 field ID 列表，顺序用于 sketch 计算 |
| `snapshot-id` | long | 计算该 blob 时的 snapshot |
| `sequence-number` | long | 计算该 blob 时的 sequence |
| `offset` / `length` | long | blob 在 Puffin 文件中的物理位置 |
| `compression-codec` | string? | `lz4` / `zstd`，缺省=未压缩 |
| `properties` | map | 自定义元信息（如 `ndv`） |

注意：DV blob 的 `snapshot-id` / `sequence-number` 在 Puffin v1 必须写 `-1`（因为 commit 还没成功，snapshot-id 未知，关联在 table metadata 里补全）。

### 2. blob 类型与社区进展

| blob type | spec 状态 | 用途 |
|---|---|---|
| `apache-datasketches-theta-v1` | v3 已纳入 | NDV 估计，Alpha sketch compact 序列化 |
| `deletion-vector-v1` | v3 新增 | Roaring Bitmap 序列化的 DV |
| `bloom-filter` / `hnsw` / `ivf-pq` | 社区推进中，未进 v3 spec | 把 BF、向量索引统一进 Puffin |

#### 2.1 `apache-datasketches-theta-v1`（[puffin-spec §apache-datasketches-theta-v1]）

Theta Sketch 是 Apache DataSketches 的"可合并去重估计器"。两个 sketch 可以 union 而不损失精度——这让"跨文件 NDV"和"跨快照 NDV"成为可能。Iceberg 用 Alpha family + 默认 seed，喂入"single-value serialization"后的字节流。`properties.ndv` 存最终估计值。

#### 2.2 `deletion-vector-v1`（[puffin-spec §deletion-vector-v1]）

DV 是 v3 的"行级删除新载体"。一个 data file 至多 1 个 DV，DV 出现后旧 position delete 可忽略。序列化布局：

```
┌──────────────────────┬──────────────┬─────────────────────┬──────────┐
│ length(4B, big-endian)│ Magic 4B     │ Roaring Bitmap 序列化│ CRC-32(4B│
│  = len(magic)+len(vec)│ D1 D3 39 64  │ (portable format)   │  big-end)│
└──────────────────────┴──────────────┴─────────────────────┴──────────┘
```

注意大小端混用：**length + CRC 用 big-endian**（兼容 Delta DV 实现），**Roaring 内部用 little-endian**。64-bit position 拆成"高 32 位 key + 低 32 位 sub-position"，每个 key 维护一个 32-bit Roaring bitmap。`properties` 必须：

- `referenced-data-file` = DV 对应的 data file location（必须等于 manifest 里的 `location`）
- `cardinality` = 被删行数
- 禁止 `compression-codec`（DV 不压缩，因为 Roaring 已自带 run-length 优化）

### 3. v3 新增：Table Statistics 与 Partition Statistics File

#### 3.1 Table Statistics File（[iceberg-spec-source §Table Statistics]）

Table Statistics 文件**就是合法的 Puffin 文件**，通过 `metadata.statistics[]` 注册。每条记录字段：

| 字段 | 含义 |
|---|---|
| `snapshot-id` | 关联的快照 |
| `statistics-path` | Puffin 文件路径 |
| `file-size-in-bytes` / `file-footer-size-in-bytes` | 文件大小与 footer 大小（用于预读 footer） |
| `key-metadata` | 加密密钥 metadata |
| `blob-metadata` | 列出 Puffin 内每个 blob 的 type / snapshot-id / sequence-number / fields / properties |

设计意图：statistics 是**可选 / 可忽略 / 可重算**的辅助数据，reader 可以选择不读；一个 snapshot 可以挂多份 statistics 文件（不同 blob 类型分开）。

#### 3.2 Partition Statistics File（[iceberg-spec-source §Partition Statistics]）

不同于 Table Statistics（Puffin 容器），Partition Statistics 是一个**普通的数据文件**（Parquet 或 ORC），每行=一个分区统计。schema：

| field id | 字段 | v1 | v2 | v3 |
|---|---|---|---|---|
| 1 | `partition` (struct) | required | required | required |
| 2 | `spec_id` | required | required | required |
| 3 | `data_record_count` | required | required | required |
| 4 | `data_file_count` | required | required | required |
| 5 | `total_data_file_size_in_bytes` | required | required | required |
| 6 | `position_delete_record_count` | optional | optional | **required** |
| 7 | `position_delete_file_count` | optional | optional | **required** |
| 13 | **`dv_count`** | — | — | **required (v3 新增)** |
| 8 | `equality_delete_record_count` | optional | optional | required |
| 9 | `equality_delete_file_count` | optional | optional | required |
| 10 | `total_record_count` | optional | optional | optional |
| 11/12 | `last_updated_at` / `last_updated_snapshot_id` | optional | optional | optional |

v3 把 `position_delete_record_count` / `position_delete_file_count` / `dv_count` / `equality_delete_*` 升级为 **required**——这是为了 v3 DV 普及后的成本估计准确度。`dv_count` 是 v3 新增字段，专门数 DV 数量。`partition` 字段按"unified partition type"组织：所有 spec 出现过的 field 都进 struct（按 field-id 升序），spec 演进时旧 spec 没的字段填 NULL。文件按 `partition` 字段升序排序（NULL FIRST）以加速扫描剪裁。

### 4. Parquet Bloom Filter 算法详解（重点）

> Bloom Filter **不在 Iceberg spec 范围**，是 Parquet 文件格式的能力；Iceberg 把 Parquet 当数据文件格式时自动获得。社区讨论把 BF 也放进 Puffin blob（v3 spec 未正式纳入）。本节算法逐字对照 [parquet-bloom-filter §全]。

#### 4.1 问题动机（[parquet-bloom-filter §Problem statement]）

Parquet 已有的谓词下推机制各有死角：

| 机制 | 适用 | 局限 |
|---|---|---|
| min/max bounds | 范围查询 `WHERE x > 10` | 高基数列范围太宽，失效 |
| Dictionary | 等值查询 `WHERE x = 'foo'` | 高基数列字典太大，writer 不写 |
| Page Index | 页级 min/max | 仍是范围，不解决"在不在"问题 |

BF 解决"高基数列等值查询"：~10 bit/值（vs dictionary 全量），无 false negative，FPP 可配置。

#### 4.2 SBBF 数据结构（[parquet-bloom-filter §Technical Approach]）

Split Block Bloom Filter (SBBF) = `z` 个 block（`1 ≤ z < 2^31`）。每个 block = **256 bits** = 8 个 word × 32 bits。每个 word 视为 32 位位数组。设计动机（Putze et al. "Cache-, Hash- and Space-Efficient Bloom filters"）：8 个独立哈希全在一个 256-bit block 内，**正好装进一个 cache line**，避免传统 BF 的 8 次随机内存访问。

#### 4.3 SALT 常量（**必背**，[parquet-bloom-filter §mask 函数]）

8 个**奇数** 32 位常量，每个 word 配一个：

```c
unsigned int32 salt[8] = {
  0x47b6137bU, 0x44974d91U, 0x8824ad5bU,
  0xa2b7289dU, 0x705495c7U, 0x2df1424bU,
  0x9efc4947U, 0x5c6bfb31U
}
```

奇数是 multiplicative hashing 双射的要求（Dietzfelbinger 算法）。**Lance 用同一组常量**，所以 Parquet BF 和 Lance BF 字节级兼容。

#### 4.4 `mask` 函数：32 位 → block

```c
block mask(unsigned int32 x) {
  block result
  for i in [0..7] {
    unsigned int32 y = x * salt[i]   // 乘法哈希，取低 32 位
    result.getWord(i).setBit(y >> 27)  // 取高 5 位作 bit 索引 (0-31)
  }
  return result
}
```

数学上：`x * salt[i]` 是 multiplicative hashing（salt 奇数 → 双射）；`y >> 27` 取高 5 位 → 均匀映射到 0-31。每个 word 设 1 个 bit，8 个 word 共 8 bit。等价于"传统 BF 的 k=8"，但全在一个 cache line 里。

#### 4.5 `block_insert` / `block_check`

```c
void block_insert(block b, unsigned int32 x) {
  block masked = mask(x)
  for i in [0..7] {
    for j in [0..31] {
      if (masked.getWord(i).isSet(j)) {
        b.getWord(i).setBit(j)
      }
    }
  }
}
```

实现上等价于 `b[i] |= mask(x)[i]`（按位或）。

```c
boolean block_check(block b, unsigned int32 x) {
  block masked = mask(x)
  for i in [0..7] {
    for j in [0..31] {
      if (masked.getWord(i).isSet(j)) {
        if (not b.getWord(i).isSet(j)) {
          return false
        }
      }
    }
  }
  return true
}
```

等价于：对每个 word，`b[i] & mask[i] == mask[i]` 必须成立，否则返回 false。8 个 bit 全在 → "probably yes"；任一 bit 不在 → "definitely no"。

#### 4.6 `filter_insert` / `filter_check`：跨块寻址

SBBF 有 `z` 个 block，怎么选 block？用高 32 位做"乘法替模"（[parquet-bloom-filter §filter_insert]）：

```c
void filter_insert(SBBF filter, unsigned int64 x) {
  unsigned int64 i = ((x >> 32) * filter.numberOfBlocks()) >> 32;
  block b = filter.getBlock(i);
  block_insert(b, (unsigned int32)x)
}
```

机制：

- 输入是 64 位 hash `h`
- **高 32 位** (`h >> 32`) × `z`，再取高 32 位 → 得到 block index `i ∈ [0, z-1]`。用乘法替代 `mod z`（Ross 2006 IBM 报告，"Efficient Hash Probes on Modern Processors"，避免慢的模运算）
- **低 32 位** (`(uint32)h`) 喂给 `block_insert` 设 bit

```c
boolean filter_check(SBBF filter, unsigned int64 x) {
  unsigned int64 i = ((x >> 32) * filter.numberOfBlocks()) >> 32;
  block b = filter.getBlock(i);
  return block_check(b, (unsigned int32)x)
}
```

一 hash 双用：高位选块，低位块内定位——不必算两次哈希。

#### 4.7 XXH64 哈希（[parquet-bloom-filter §hash function]）

> To use an SBBF for values of arbitrary Parquet types, we apply a hash function to that value - at the time of writing, xxHash, using the function XXH64 with a seed of 0 and following the specification version 0.1.1.

- 算法：**XXH64**（xxHash 64-bit 版）
- seed = 0
- 输入：Parquet 列值的 plain encoding 字节
- 输出：64-bit unsigned int，即 `h`，喂给 `filter_insert/filter_check`

选 XXH64 的理由：极快的非加密哈希（比 MD5/SHA 快 10×+），分布性足以做 BF，确定性（固定 seed=0，跨实现一致）。

#### 4.8 FPP 公式（[parquet-bloom-filter §Sizing an SBBF]）

SBBF 的 FPP 没有闭式解，用 Putze et al. 论文方程 3 计算。spec 给的样本：

| Bits per insert | FPP |
|---|---|
| 6.0 | 10% |
| 10.5 | 1% |
| 16.9 | 0.1% |
| 26.4 | 0.01% |
| 41 | 0.001% |

具体例子（spec 原文）：1024 blocks (256 KB) + 26,214 hash values → FPP ≈ 1.26%（10:1 ratio）；插入 52,428 → 5:1 → FPP 18%；插入 13,107 → 20:1 → FPP 0.04%。FPP 由 writer 在初始化时根据预期 NDV 配置。

#### 4.9 文件布局与 Thrift schema（[parquet-bloom-filter §File Format]）

每个 BF 只属于一个 column chunk。文件布局两种：

1. 所有 BF 集中在文件末尾（row groups 之后、page indexes 之前）
2. BF 穿插在 row group 之间

Thrift schema：

```thrift
struct SplitBlockAlgorithm {}
union BloomFilterAlgorithm {
  1: SplitBlockAlgorithm BLOCK;
}

struct XxHash {}
union BloomFilterHash {
  1: XxHash XXHASH;
}

struct Uncompressed {}
union BloomFilterCompression {
  1: Uncompressed UNCOMPRESSED;
}

struct BloomFilterHeader {
  1: required i32 numBytes;
  2: required BloomFilterAlgorithm algorithm;
  3: required BloomFilterHash hash;
  4: required BloomFilterCompression compression;
}

struct ColumnMetaData {
  14: optional i64 bloom_filter_offset;       // BF 数据起始字节偏移
  15: optional i32 bloom_filter_length;       // 2.10+ 新增，单次 IO 读完
}
```

注意：`BloomFilterAlgorithm` union 只有 `BLOCK`（SBBF），`BloomFilterHash` 只有 `XXHASH`，`BloomFilterCompression` 只有 `UNCOMPRESSED`。扩展点预留但未用——意味着 Parquet BF 暂不支持其他算法/哈希/压缩。

#### 4.10 加密（[parquet-bloom-filter §Encryption]）

敏感列的 BF 泄露"值是否出现"的信息，所以应加密。两个 module（header + bitset）各自 AES-GCM 加密，复用列密钥，但 AAD module type 不同：

| Module | AAD type |
|---|---|
| BloomFilter Header | 8 |
| BloomFilter Bitset | 9 |

### 5. 生态视角对比

| 维度 | Parquet BF | Lance BF | Puffin blob BF（社区推进） |
|---|---|---|---|
| 算法 | SBBF | SBBF（同 salt + XXH64） | 待定 |
| 粒度 | row group × column chunk | zone（~8192 行） | 整列或自定义 |
| 索引地位 | 文件内 footer 引用 | 表级 first-class | Puffin blob，表级事务化 |
| 增量维护 | 不支持 | 支持（rebuild_zones） | 支持（重写 blob） |
| 与 row_id 联动 | 无 | 强 | 待定 |

## 陷阱与边界

1. **Puffin snapshot-id = -1 不是 bug**：DV blob 在 Puffin v1 必须写 -1，因为 Puffin 写入时 commit 还没成功；snapshot 关联在 table metadata 的 `statistics` 字段补全。看到 -1 不要当成错误。
2. **DV 大小端混用**：length/CRC big-endian，Roaring 内部 little-endian。这是为了**兼容 Delta DV 实现**，跨格式互操作时不要重排序。
3. **Parquet BF 不在 Iceberg spec**：把 Parquet BF 当成"Iceberg 的能力"是误读；它是 Parquet 文件格式的能力，Iceberg 只是用了 Parquet。社区讨论把 BF 塞进 Puffin blob 是另一回事（v3 未纳入）。
4. **`bloom_filter_length` 是 2.10+ 才有**：老文件没这字段，reader 要先读 header 才知道大小；新文件应该写，让 reader 单次 IO 读完。
5. **DV 与 position delete 的关系**：v3 表里 DV 出现后，旧 position delete **可忽略**（不是删除）。reader 优先读 DV，没 DV 才回退读 position delete file。
6. **Partition Statistics 不需要 Puffin**：它是普通 Parquet/ORC 文件，schema 固定；和 Table Statistics（必须是 Puffin）走两套机制。
7. **`total_record_count` 可能是 NULL**：有 equality delete 或 v2 position delete 时需要读 data 才能精确算，实现可以写 NULL 表示"未知"。
8. **SALT 常量是固定的**：跨实现必须用同一组 8 个常量，否则 BF 不互通。Lance 用的就是这一组，所以 Lance/Parquet BF 字节级兼容——这是个经常被忽视的工程契约。

## 参考文献

- [1] Apache Iceberg. *Puffin file format spec*. `/specs/iceberg/apache-iceberg__puffin-spec-source.md`
- [2] Apache Iceberg. *Iceberg Spec v3 — Partition Statistics / Table Statistics*. `/specs/iceberg/apache-iceberg__spec-source.md` §1195-1285
- [3] Apache Parquet. *Parquet Bloom Filter*. `/specs/parquet/apache-parquet__bloom-filter.md`
- [4] Putze, Sanders, Singler. *Cache-, Hash- and Space-Efficient Bloom filters*. JEA, 2010.
- [5] Dietzfelbinger et al. *A reliable randomized algorithm for the closest-pair problem*. 1997.
- [6] Ross, K. A. *Efficient Hash Probes on Modern Processors*. IBM Research Report RC24100, 2006.
- [7] 工程文档 `/diagrams/iceberg-v3-structure-doc.md` §10 Puffin / §14 Bloom Filter

<div style="page-break-after: always;"></div>

# Module 10 · Lance 索引族与独立向量 DB

> Part IV 索引与统计层 · 第 2 讲
> 来源：[lakehouse-wiki__hnsw] · [lakehouse-wiki__ivf-pq] · [lakehouse-wiki__diskann] · [lakehouse-wiki__quantization] · [lakehouse-wiki__ann-index-comparison] · [lakehouse-wiki__milvus] · [lakehouse-wiki__pgvector] · [lakehouse-wiki__vector-db-comparison] · [lakehouse-wiki__vector-database]

## Why · 湖原生索引与独立向量 DB 的边界

Module 9 讲的是"Iceberg 侧的索引与统计"——Puffin blob、Parquet BF 都依附于数据文件。这一讲反过来：**当向量成为主要负载时，索引该长在哪？** 两条路：

1. **湖原生索引**：索引和数据同居一处（Lance Format 把 vector index 作为 first-class 公民，与 fragments 共存；Parquet BloomFilter 字节级兼容）；引擎直接读，零服务化运维。代价：写多读少 / 大量 CRUD 时图结构维护成本高。
2. **独立向量 DB**：Milvus / Qdrant / pgvector 等独立系统，专门为向量检索设计，分布式 / 高 QPS / GPU 加速一应俱全。代价：与湖双写、一致性强迫症、运维复杂度。

[lakehouse-wiki__vector-database §五大派别] 把"向量数据库"分成五类：专用分布式 / 嵌入式湖原生 / 搜索引擎扩展 / 传统 DB 扩展 / 湖仓侧索引。本讲聚焦 Lance 的索引族（湖原生路径）和三个最有代表性的独立向量 DB（Milvus / pgvector / Qdrant），以及它们各自背后的算法：HNSW / IVF-PQ / DiskANN / 量化家族。读完应该能回答："我有 N 亿向量、Y GB 内存、Z ms 延迟目标，该选哪个？"

## How · 算法、对比、选型

### 1. Lance 索引族（湖原生路径）

Lance Format 把索引提升为**表级 first-class 对象**——和 fragments 同源、可版本化、可增量重建。索引族覆盖标量 + 向量 + 全文：

| 索引类型 | 解决的问题 | 关键设计 |
|---|---|---|
| **BloomFilter** | 高基数列等值查询 | 与 Parquet SBBF **字节级兼容**（同一组 SALT + XXH64），zone 粒度（~8192 行），支持 `rebuild_zones` 增量重建 |
| **Zone Map** | 范围剪裁 | 每 zone 存 min/max/null_count，类似 Parquet page statistics 但粒度更粗 |
| **BTree** | 范围 + 等值 | B+ 树，有序键 + row_id 列表，适合 `created_at BETWEEN ... AND ...` |
| **Bitmap** | 低基数列过滤 | 位图，每个值一个 bitmap，适合 `status = 'active'` |
| **Label List** | 多值标签过滤 | 倒排 value → row_id list，适合 `tags contains 'ai'` |
| **FTS (N-gram + BM25)** | 全文检索 | 倒排（Freq + Position + Skip list）+ BM25，支持 phrase / proximity |
| **HNSW / IVF-PQ** | 向量 ANN | 见 §2 / §3 |
| **System (Fragment Reuse / MemWAL)** | 系统级优化 | Fragment 复用索引 + 内存 WAL 加速写入 |

Lance 的工程化优势（vs Parquet 内 BF）：

1. **粒度可选**：zone（~8192 行）/ fragment / file 三档，不像 Parquet 锁死在 row group × column chunk
2. **first-class 索引**：索引本身是表元数据的一部分，commit 时事务化登记，可 time-travel
3. **增量重建**：`rebuild_zones` 只重写受影响 zone，不必整体重建
4. **与 row_id 联动**：Lance 的 row_id 是 first-class，索引引用 row_id；删除 = 标记 tombstone，索引照常工作

### 2. HNSW · 分层可导航小世界图（[lakehouse-wiki__hnsw]）

#### 2.1 算法直觉

HNSW = "向量版分层跳表"。Watts-Strogatz (1998) 证明："规则图 + 少量长边" → 任意两点 log(N) 步可达（六度分隔）。HNSW 把这个性质搬到向量空间：上层稀疏（长边）、下层密集（短边），从顶层 entry point 贪心下降。

```
Layer 2  ●────●─────────────────●         (稀疏, 长边)
         │    │
Layer 1  ●─●─●─●─●─────●─●                 (中密度)
         │ │ │ │ │     │ │
Layer 0  ●●●●●●●●●●●●●●●●●●●●●●●●●●       (全量, 短边)
```

每点按概率 `p^L`（`p ≈ 1/e`）出现在第 L 层，所以每升一层点数 ÷ e。

#### 2.2 查询流程

```
def search(query, ef, K):
    ep = entry_point
    for layer in reversed(range(max_layer)):
        ep = greedy_search_layer(query, ep, ef=1, layer)   # 上层 ef=1
    W = greedy_search_layer(query, ep, ef, layer=0)         # 底层用 ef
    return top_K(W, K)
```

- 上层只维护 1 个候选，快速跳到 query 邻域
- 底层 ef 控制 recall vs latency
- 总复杂度 O(log N) 步

#### 2.3 三个核心参数（[lakehouse-wiki__hnsw §Engineering Details]）

| 参数 | 含义 | 典型值 |
|---|---|---|
| **M** | 每点邻居数（双向） | 16-64 |
| **efConstruction** | 构建时搜索队列大小 | 100-500 |
| **efSearch (ef)** | 查询时搜索队列大小 | 16-512 |

调参直觉：M 决定图质量上限（离线决定）；ef 是 "recall vs latency" 在线旋钮。

#### 2.4 删除问题

HNSW 是图结构，删点会断边。两种方案：

| 方案 | 代价 |
|---|---|
| Tombstone 标记 | 查询跳过标记点；图结构不修，逐渐退化 |
| 周期性全量重建 | 干净但贵 |

生产实践：tombstone + 每周重建 L0。这就是 HNSW 在"频繁 CRUD"场景不如 IVF-PQ 的根本原因。

#### 2.5 内存估算

```
Total memory ≈ N × (d × 4 bytes  +  M × 8 bytes × 2)
             = N × (vector        +  graph)

Example: 100M × 768d float32 + M=32
   = 1e8 × (3072 + 512) = 358 GB   → 必须 IVF-PQ 或 DiskANN
```

#### 2.6 Filter-aware 三流派（[lakehouse-wiki__hnsw §Section 4]）

| 流派 | 机制 | 代价 | 代表 |
|---|---|---|---|
| Pre-filter | 先 SELECT 满足条件的子集，再 ANN | 子集小时退化 brute force | pgvector, Qdrant payload |
| In-filter | 图遍历时跳过不满足的点 | 最佳延迟/recall 平衡 | Qdrant（native）, Weaviate |
| Post-filter | 先 ANN 取 TopN，再过滤 | 过滤率高时返回 < K | 早期 FAISS |

经验：过滤选择性 > 90% → pre-filter；低选择性 → in-filter；简单场景 → post-filter + 大 TopN。

### 3. IVF-PQ · 倒排 + 乘积量化（[lakehouse-wiki__ivf-pq]）

#### 3.1 算法两段式

**IVF（Inverted File）**：k-means 聚成 `nlist` 个桶，每向量归到最近 centroid。查询：算 query 到所有 centroid 距离 → 选 `nprobe` 个最近桶 → 只在桶内搜。

**PQ（Product Quantization）**：把 D 维向量切 M 段，每段独立 k-means 到 256 个子中心（8-bit）。例：D=128, M=16 → 每段 8 维，原 512 字节 → 16 字节（32× 压缩）。

#### 3.2 ADC（Asymmetric Distance Computation）

查询时：

1. Query 切 M 段，每段算到 256 个子中心的距离 → M × 256 查找表
2. 文档向量压缩成 M 字节 `[c_0, c_1, ..., c_{M-1}]`
3. `Distance(q, doc) = Σ table[i][c_i]`——纯查表 + 累加，无乘加

设计动机：距离计算 O(M) 查表 vs O(D) 乘加，且 M 个查找表可 SIMD 并行。

#### 3.3 关键参数

| 参数 | 含义 | 典型 |
|---|---|---|
| `nlist` | IVF 桶数 | √N ~ 4√N |
| `nprobe` | 查询时扫的桶数 | 1-128 |
| `M` (PQ 段数) | 压缩粒度 | D/8 ~ D/4 |
| `nbits` | 每段位数 | 8（256 子中心）|

recall vs nprobe 典型曲线：nprobe=1 → 50%；nprobe=16 → 95%；nprobe=256 → 99%。

#### 3.4 100M × 768d 标准配方

```
nlist    = 16384       (~ √N)
nprobe   = 32          (recall ~97%)
M        = 96          (D/8, 更激进压缩)
nbits    = 8

→ 每向量压缩到 ~12 字节 · 内存 ~1.2 GB
```

#### 3.5 增量写入的弱点

PQ 的 codebook 是基于训练数据分布学的。新数据分布漂移 → 旧 codebook 失配 → recall 下降。生产实践：批构建最优；增量需要定期 retrain + 重建。

### 4. DiskANN · 磁盘友好的十亿级 ANN（[lakehouse-wiki__diskann]）

#### 4.1 设计动机

| 方案 | 1B × 768d 资源 |
|---|---|
| HNSW in-memory | 3 TB RAM → 必须分布式 |
| IVF-PQ (20× 压缩) | 150 GB RAM → 单机可行但精度下降 |
| **DiskANN** | ~200 GB NVMe + 30 GB 内存 → 单机高精度 |

DiskANN 把"绝大多数数据放 SSD"，内存只放 ~10% 的 PQ 压缩版 + 入口点。

#### 4.2 Vamana 图 + α-RNG 剪枝（[lakehouse-wiki__diskann §2]）

HNSW vs Vamana 对比：

| 维度 | HNSW | Vamana |
|---|---|---|
| 层数 | 多层（log N 层） | 单层 |
| 边选择 | 最近 M 邻居 | **α-RNG 剪枝** |
| 入口点 | 固定顶层 entry | 随机/指定 |
| 布局 | 散落指针 | **邻居 + 原向量打包** |
| 适配 | 内存 | SSD |

**α-RNG 剪枝**：对每个节点 v，候选邻居按距离排序。对每个候选 c：若 `dist(v, c) < α × dist(existing_neighbor, c)`，则加 c 为邻居；否则跳过（冗余）。效果：图稀疏但"覆盖方向完备"——少量跳数即达目标。`α=1.0` 是严格 RNG；2024 典型 `α=1.2-1.4`。

#### 4.3 磁盘友好布局

每个节点在 SSD 上的记录：

```
[node_id] [num_neighbors] [neighbor_id × K] [original_vector (float)]
```

一次 4KB 随机读：拿到当前节点的邻居列表 + 原始向量（做精确距离）。每跳 1 次 SSD 读 → 总查询 10-20 次 SSD 读。

#### 4.4 查询流程

1. 内存中用 PQ 版本快速找候选入口点
2. 从入口点贪心搜索：读 SSD 拿邻居 + 用 PQ 距离快速筛
3. 每 K 轮用原向量（读 SSD）做一次精确验证
4. ef 队列全是 visited → 终止，返回 TopK

总 SSD I/O：10-50 次随机读。

#### 4.5 硬件门槛（必读）

- **NVMe SSD 必备**：随机读 IOPS > 100k；SATA SSD 只有 ~10k，DiskANN 查询塌缩到 100ms+
- 推荐型号：Intel Optane / Samsung 980 Pro / Micron 9400
- 内存：数据总量 × d × 4 × 10-15%（PQ + 图元数据）
- **共享文件系统上的 NVMe**：I/O 延迟增加，影响查询——不要用

#### 4.6 变体

- **FreshDiskANN (2021)**：在线 insert/delete，memory delta + 后台合并
- **Filtered DiskANN (2023)**：带 metadata filter，支持 pre/in-filter
- **OOD-DiskANN**：query 分布 ≠ index 分布的场景

### 5. 量化家族（[lakehouse-wiki__quantization]）

四大类，压缩比 × 精度损失对偶曲线：

| 方案 | 压缩比 | Recall 损失 | 1 亿×1024 维内存 |
|---|---|---|---|
| float16 | 2× | ~0 | 200 GB |
| int8 SQ | 4× | 1-2% | 100 GB |
| int4 SQ | 8× | 3-5% | 50 GB |
| PQ (M=16, 8-bit) | ~256× | 5-10% | ~4 GB |
| Binary + rerank | ~32× mem + rerank | 恢复到 <2% | ~12 GB + 外部 rerank |
| Matryoshka 256 | 4× | 3-8% | 100 GB |
| Matryoshka 256 + int8 | 16× | 5-10% | 25 GB |

#### 5.1 SQ（Scalar Quantization）

每维 float32 → int8/int4，把 `[-1.0, 1.0]` 切 256 段（或 16 段）。最简单，几乎所有向量库都支持；几乎无精度损失（典型 Recall@10 下降 <2%）。生产 fallback：PQ 太激进就回退 SQ。

#### 5.2 PQ

见 §3。M 段独立 k-means。**OPQ**（PCA 旋转后再 PQ）+3-5% 精度；**FP8 PQ**（8-bit 浮点 codebook）精度更好。

#### 5.3 BQ（Binary Quantization）

每维只留符号位（1 bit），距离用 Hamming。1024 维 float32 (4KB) → 128 字节（32× 压缩）。**单独 BQ 质量差**（Recall 损 20-40%），但配合 rerank 两阶段：

```
Binary Hamming 粗召回 10,000 → float32 精修 1,000 → Rerank Top 10
```

这是 2024-2026 极致省内存的新范式。Cohere embed-v3/v4 / OpenAI text-embedding-3 / BGE-M3 都已支持。

#### 5.4 Matryoshka Embeddings（NeurIPS 2022，2024+ 主流）

训练时用嵌套维度损失，让同一向量的"前 64/256/512/1024 维"都是合法 embedding。可后截断——不必重训。OpenAI text-embedding-3 (1536/3072 → 256/512/1024)、Nomic Embed v1.5、BGE-M3、Jina v3 都支持。

**与其他量化正交可叠加**：Matryoshka 256 维 + int8 SQ = 16× 压缩。

#### 5.5 陷阱

- PQ codebook 必须在**自己数据子样**上训练，公开数据训出来的 codebook 在你的数据上 Recall 可能崩
- Binary 不配 rerank 等于自杀
- Matryoshka 截断后**必须重新 L2 归一化**，否则 cosine 距离错

### 6. 独立向量 DB 三大代表

#### 6.1 Milvus（[lakehouse-wiki__milvus]）

定位：分布式云原生向量数据库，亿到十亿规模主力。架构：Proxy + Coordinator(Root/Data/Query) + DataNode / QueryNode / IndexNode + Pulsar/Kafka + Object Storage。

- **甜区**：上亿向量 + 高并发 + 多租户 SaaS + 需要独立向量基础设施
- **2.4+ 新**：GPU index（CAGRA）、强化 Scalar Filtering；2.5+ 加 Full-Text Search (BM25)
- **反模式**：< 千万向量，运维成本超过收益——选 pgvector / LanceDB
- **生产关键**：index 策略 × segment 大小 × consistency level 组合决定 p99
- **Ops 复杂度**：8 个组件 + 外部依赖（Pulsar + 对象存储），至少 1-2 FTE 专职运维
- **一致性四档**：Strong / Bounded（默认）/ Eventually / Session；推荐 Bounded

#### 6.2 pgvector（[lakehouse-wiki__pgvector]）

定位：PostgreSQL 扩展。**"如果 PG 能搞定，就别上向量 DB"** 的代表。

- **甜区**：< 千万向量 + 已有 PG 主数据 + 需要向量 + 事务强一致
- **类型矩阵**：`vector(N)` / `halfvec(N)` (FP16) / `sparsevec(N)` / `bit(N)`（BQ 基础）
- **距离函数**：`<->` (L2) / `<#>` (Neg IP) / `<=>` (Cosine) / `<+>` (L1, 0.7+) / `<~>` (Hamming)
- **索引**：HNSW (0.5.0+) 生产默认；IVF-Flat 省内存
- **0.6-0.7+ 突破**：filter selectivity 自动评估——高选择性 seq scan + ANN，中等 HNSW filter-aware；逼近 Qdrant/Milvus 精度
- **迁移信号**：规模超千万 HNSW 内存吃不下；QPS 几千读副本也撑不住 → 上 Milvus

#### 6.3 Qdrant（[lakehouse-wiki__vector-db-comparison]）

定位：Rust 实现，**filter-aware 图搜索之王**。在图遍历期间做 metadata 过滤（不是 pre 也不是 post），latency/recall 平衡最佳。甜区：强结构化过滤（多租户 / 复杂 WHERE）+ 中等规模 + Rust affinity。

### 7. 选型决策（综合 [lakehouse-wiki__ann-index-comparison] + [lakehouse-wiki__vector-db-comparison]）

#### 7.1 索引选型速查

| 规模 | 内存预算 | 推荐 |
|---|---|---|
| < 1M | 不紧 | Flat |
| 1M-10M | 充足 | HNSW |
| 10M-100M | 紧 | IVF-PQ 或 HNSW + 量化 |
| 100M-1B | SSD 充足 | DiskANN |
| > 1B | 成本敏感 | DiskANN 或分片 HNSW |

#### 7.2 系统选型决策树

```
规模?
├─ < 千万 + 已有 PG ─────────────→ pgvector
├─ 千万 - 1 亿 ─── 湖仓一体化?
│   ├─ 是 · 数据在湖 ────────────→ LanceDB
│   ├─ 否 · 需强过滤 ─────────────→ Qdrant
│   └─ 否 · 要开箱模块 ─────────→ Weaviate
├─ 1-10 亿 ─── 运维预算?
│   ├─ 低 · 要托管 ─────────────→ Pinecone / Zilliz Cloud
│   ├─ 中 · 能建 SRE ────────────→ Milvus
│   └─ 高 · 自运维 ─────────────→ Milvus 自建
└─ 10 亿+ ───────────────────────→ Milvus 分布式
```

#### 7.3 100M × 768d 实测对比（[lakehouse-wiki__ann-index-comparison §Performance Numbers]）

| 索引 | 内存 | p99 延迟 | Recall@10 |
|---|---|---|---|
| Flat | 300 GB | 20s（不可行） | 100% |
| HNSW | 360 GB | 10-50 ms | 99% |
| IVF-PQ | 30-60 GB | 30-100 ms | 95-99% |
| DiskANN | 30 GB + 300 GB SSD | 5-15 ms | 99% |
| Binary + HNSW 精修 | 10 GB + 300 GB | 20-50 ms | 95% |

## 陷阱与边界

1. **"小规模上 Milvus 是过度"**（[lakehouse-wiki__milvus §5]）：千万以下用 Milvus 纯属浪费，组件复杂度 >> 收益。LanceDB / pgvector 是更轻的选择。
2. **HNSW M 调太大**（> 64）：内存爆 + 构建慢 + recall 边际收益递减。M=16 已经够好，M=64 只在硬 recall 需求时用。
3. **ef 不调**：用默认 10-16 → recall 只有 80-90%，业务感觉"向量检索不准"。ef=40 够，99%+ 要 ef=200。
4. **IVF-PQ 不 train 就 add**：IVF 必须先 train centroid；漏 train 直接报错或 recall 崩。
5. **nlist 调太大**：桶太多，找最近桶本身都贵。`nlist = √N ~ 4√N` 是经验上限。
6. **DiskANN 上 SATA SSD**：随机 IOPS 不够 → 性能塌缩到 100ms+。NVMe 是硬门槛，不是建议。
7. **Binary 不配 rerank**：单独 BQ 质量差到不能用，必须两阶段。
8. **Matryoshka 截断不重新归一化**：截断后向量模长变了，cosine 距离全错。
9. **PQ codebook 用公开数据训**：公开 benchmark（SIFT/GloVe/DEEP）分布规整，你的数据可能长尾聚集——codebook 失配，Recall 比论文低 10%+。**自家数据训 codebook** 是铁律。
10. **HNSW 频繁 UPSERT/DELETE 不重建**：图质量逐渐退化，recall 缓慢下降，半年后业务感觉"检索变差了"——通常发现得太晚。
11. **公开 benchmark 直接套**：自家数据分布不同，"自家数据 benchmark 比公开数据重要 10×"（[lakehouse-wiki__ann-index-comparison §Benchmark Pitfalls]）。
12. **Catalog 外包**：在向量 DB 里重建 user_id/权限/分类，不接湖——这是 Module 12 范式 C 的典型反模式，治理层应该统一到 Catalog。

## 参考文献

- [1] [lakehouse-wiki] HNSW · Hierarchical Navigable Small World. `/wikis/lakehouse-wiki__hnsw.md`
- [2] [lakehouse-wiki] IVF-PQ · 倒排 + 量化的 ANN 索引. `/wikis/lakehouse-wiki__ivf-pq.md`
- [3] [lakehouse-wiki] DiskANN · 磁盘友好的十亿级 ANN. `/wikis/lakehouse-wiki__diskann.md`
- [4] [lakehouse-wiki] Quantization · 向量压缩策略. `/wikis/lakehouse-wiki__quantization.md`
- [5] [lakehouse-wiki] ANN Index Comparison. `/wikis/lakehouse-wiki__ann-index-comparison.md`
- [6] [lakehouse-wiki] Milvus · 分布式向量数据库. `/wikis/lakehouse-wiki__milvus.md`
- [7] [lakehouse-wiki] pgvector · PostgreSQL 向量扩展. `/wikis/lakehouse-wiki__pgvector.md`
- [8] [lakehouse-wiki] Vector DB Comparison. `/wikis/lakehouse-wiki__vector-db-comparison.md`
- [9] [lakehouse-wiki] 向量数据库 · Vector Database. `/wikis/lakehouse-wiki__vector-database.md`
- [10] Malkov & Yashunin. *Efficient and robust approximate nearest neighbor search using HNSW*. 2016. arxiv.org/abs/1603.09320
- [11] Jégou et al. *Product Quantization for Nearest Neighbor Search*. TPAMI 2011.
- [12] Subramanya et al. *DiskANN: Fast Accurate Billion-point Nearest Neighbor Search on a Single Node*. NeurIPS 2019.
- [13] Kusupati et al. *Matryoshka Representation Learning*. NeurIPS 2022.

<div style="page-break-after: always;"></div>

# Module 11 · Catalog 全景与 Iceberg REST 协议

> Part V Catalog 与治理层 · 第 1 讲
> 来源：[lakehouse-wiki__catalog-strategy] · [lakehouse-wiki__catalog-landscape] · [lakehouse-wiki__iceberg-rest-catalog] · [lakehouse-wiki__polaris] · [lakehouse-wiki__unity-catalog] · [lakehouse-wiki__nessie] · [lakehouse-wiki__gravitino] · [iceberg-rest-catalog-openapi]

## Why · Catalog 为什么从"字典表"升级成"治理平面"

Hive Metastore (HMS) 时代的 Catalog 是"表注册中心"——对象类型 = Table + Partition + Column，协议 = Thrift RPC，权限/血缘/审计全部外接（Ranger / Sentry / Atlas / DataHub）。这套在 Hadoop 数仓里跑了十年，但 2024-2026 湖仓时代暴露三个缺口：

1. **多模资产无处安放**：向量索引、ML 模型、Volume（非结构化文件）、AI Function——HMS schema 装不下。
2. **协议封闭**：Thrift + Hive schema，新引擎要适配就得改 client；多引擎 × 多 Catalog 矩阵爆炸。
3. **治理碎片化**：权限在 Ranger、血缘在 DataHub、审计在各处——合规查询"谁访问了这张表"无法回答。

[lakehouse-wiki__catalog-strategy §1] 把范式转变概括为："Catalog 从'字典表'升级成了'治理平面'"。这是 2024-2026 lakehouse 架构最重要的变化之一。本讲把这条演进线讲清楚，重点深挖 Iceberg REST Catalog 协议（所有新 Catalog 的基线），最后给出选型决策树。

## How · 演进史、选手对比、协议深挖

### 1. 演进史三阶段（[lakehouse-wiki__catalog-strategy §5]）

```
阶段 1 · 字典时代 (2010s)        阶段 2 · 协议时代 (2020-2023)        阶段 3 · 治理平面时代 (2024-2026)
┌──────────────────────┐         ┌──────────────────────┐            ┌──────────────────────┐
│ HMS · 只注册表         │         │ Iceberg REST Catalog  │            │ UC OSS · Polaris TLP │
│ 权限/血缘/审计全部外接  │ ──→    │ 引擎可插拔             │ ──→       │ Gravitino TLP        │
│ Thrift RPC            │         │ 治理仍外接             │            │ Catalog 直接管        │
│                       │         │ 多引擎同读写            │            │ 表 + 向量 + 模型 + V  │
└──────────────────────┘         └──────────────────────┘            └──────────────────────┘
```

阶段 3 的关键事件：

- **2024-06**：Databricks 把 Unity Catalog 核心 OSS（LF AI & Data 沙箱）
- **2024-08**：Snowflake 把 Polaris 捐给 Apache 孵化器
- **2025-06-03**：Gravitino 毕业 Apache TLP
- **2026-02-19**：Polaris 毕业 Apache TLP（1.3+ 是首个 TLP 系列版本）

### 2. 六大选手对比（[lakehouse-wiki__catalog-landscape]）

| 维度 | HMS | Iceberg REST | Nessie | Unity Catalog | Polaris | Gravitino |
|---|---|---|---|---|---|---|
| **定位** | 传统注册中心 | 协议标准 | Git-like | 多模资产+治理 | 纯净 REST+权限 | 多源联邦 |
| **多模资产** | ❌ | ❌ | 部分 | ✅ 最全 | ❌ | 部分 |
| **协议** | Thrift | REST | 自有+REST | 自有+REST | REST | 适配多种 |
| **分支/标签** | ❌ | ❌ | ✅ | 限定 | ❌ | ❌ |
| **RBAC** | 靠 Ranger | 实现决定 | 实现决定 | ✅ 最强 | ✅ | 部分 |
| **血缘/审计** | ❌ | ❌ | 部分 | ✅ | 审计 | ✅ |
| **成熟度** | 最高 | 协议成熟 | 中高 | 中 | 新 | 新 |
| **生态锚点** | Hadoop | Iceberg 社区 | Dremio | Databricks/LF | Snowflake | Datastrato |

### 3. 各家设计差异

#### 3.1 HMS · 锁为基础的存量兼容

- 设计假设：对象 = Table+Partition+Column，Thrift RPC，表锁
- 唯一存在理由："你已经在跑"
- v4.0 将废弃 file-system based commit（unsafe in object stores）
- 2026 年新项目不应选 HMS，只作为兼容层

#### 3.2 Nessie · Git-like 工作流（[lakehouse-wiki__nessie]）

核心：跨表原子 commit + branch/tag/merge。

```
Commit C  (parent=B, op=[add_table(a)])
Commit B  (parent=A, op=[update_metadata(b)])
Commit A  (root)
```

每写一次 = 一个 commit，分支指向某 commit，**切换分支几乎零成本**（只改指针）。

**原子性边界（重要）**：
- ✅ 通过 Nessie Catalog 的写入参与跨表事务
- ❌ 绕过 Nessie 直接写 S3 的不参与
- ❌ 多引擎混用（Trino 用 Nessie，Spark 用 HiveCatalog 同时写同表）→ Nessie 只看到 Trino 那半

**典型场景**：ETL 失败半截污染生产表 → 在 branch 上跑，失败丢弃；数据发布前 review → diff 两个 branch；审计 → checkout tag。

**与 Iceberg spec multi-table commit 的区别**：

| 维度 | Nessie 跨 commit | Iceberg REST multi-table |
|---|---|---|
| 粒度 | Catalog 级 commit graph | 单次 REST API 调用 |
| 典型场景 | 长期 ETL branch / WAP | 单应用协调 2-3 表原子写 |
| 分支能力 | first-class | 无 |
| 实现复杂度 | 高（要 Nessie server） | 中 |

**Version Store 选型**：RocksDB（测试）/ JDBC Postgres（生产主流，HA）/ MongoDB / DynamoDB（AWS）/ BigTable（GCP）。生产推荐 Postgres + Multi-AZ。

**最大坑**：Nessie GC 和 Iceberg `expire_snapshots` 不能同时跑——前者是 mark-and-sweep 两阶段，后者会清掉前者还引用的 snapshot。**Nessie 栈下只用 Nessie GC 单一清理路径**。

#### 3.3 Unity Catalog · 多模资产 + 治理最强（[lakehouse-wiki__unity-catalog]）

**关键澄清：OSS ≠ 商业版**

| 能力 | UC OSS (0.x, LF 沙箱) | Databricks UC 商业 |
|---|---|---|
| 三层命名 + 基础 RBAC | ✅ | ✅ |
| Table CRUD + Iceberg REST 兼容 | ✅ | ✅ |
| Volume · Function · Model | 部分定义层 | ✅ 完整运行时 |
| Vector index / AI 资产 | ❌ 未完全开源 | ✅ |
| 列级 lineage | ⚠️ 实验 | ✅ 生产级 |
| 行级过滤 / 列级 mask | ❌ | ✅ |
| Delta Sharing | 协议定义 | 托管服务 + UI |

**最危险的误读**：把商业版的 AI 治理、列级 lineage、多模资产能力当成 OSS 能力。OSS 主要给核心 Catalog API + 基础 RBAC，"多模/AI-native"叙事大部分来自 Databricks 平台其他组件（MLflow / Photon / AI Gateway / Lineage service）配合 UC 治理入口——不是 UC OSS 单独能交付的。

**架构**：Clients (Spark/Databricks, Trino, Flink, MLflow) → UC Server (REST API + AuthN/AuthZ + Metadata Engine + Lineage Tracker + Audit Log + Delta Sharing) → Postgres (metadata) + S3/ADLS (data)。

**三层命名**：`catalog.schema.resource`，6 种资源类型（Table / Volume / Model / Function / Vector Index / Materialized View）共享一个权限模型：

```sql
GRANT SELECT ON prod_ai.recommender.user_features TO group_data;
-- 对 Model / Volume / Function 等同样语法
```

**列级 lineage**：解析 query plan，提取"哪些列被读→哪些列被写"，存到 lineage store。**异步**捕获，不适合实时——小时级治理审计可以。

**Iceberg REST 兼容**：UC 同时暴露 Iceberg REST 协议，非 Databricks 引擎（Trino / Spark OSS / Flink / Starburst）可读同一份 metadata。

#### 3.4 Polaris · 纯净 REST + RBAC（[lakehouse-wiki__polaris]）

**关键区分**：Apache Polaris (OSS) ≠ Snowflake Open Catalog (商业)。同代码库，不同产品。

- **定位**：Iceberg-native 纯实现（无协议扩展、无多模资产）+ RBAC
- **时间线**：Snowflake 2024-06 发布 Open Catalog → 2024-08-09 捐 Apache 孵化 → 2026-01 发布 1.3.0-incubating → 2026-02-19 毕业 TLP（18 个月孵化，6 个 release，~100 contributors）
- **核心能力**：Iceberg REST v1 协议 + Credential Vending（2026 新增 SigV4 / KMS per-catalog / location restrictions）+ 多云后端 + Generic Table (1.3 GA，支持非 Iceberg 表元数据)
- **不做**：向量表 / 模型注册 / lineage / Volume（留给上层）

**三层 RBAC**：

```
Principal (identity/user)
  ↓ assigned
Principal Role (identity role)
  ↓ assigned
Catalog Role (resource role)
  ↓ authorized to
Catalog / Namespace / Table
```

例：`sales_analyst` (Principal) 有 `analyst` (Principal Role) → 得到 `read_sales_catalog` (Catalog Role) → 授权 SELECT on `prod.sales.*`。

**Credential Vending 5 步**：

1. Client 携 OAuth token 调 Polaris
2. Polaris 验权限
3. Polaris 调 AWS STS，请求限定到特定 S3 prefix 只读的短期 token
4. 返回短期 token（TTL ~15 min）给 Client
5. Client 用短期 token 直连 S3

好处：客户端不持有长期凭证、最小权限、每次 vending 留审计痕迹。

**"纯净 = 能力外包"——叙事的另一面**（[lakehouse-wiki__polaris §Reality Check]）：

| 不做 | 代价（你或上层系统要补） |
|---|---|
| 多模资产（向量/模型/Volume） | 用 Unity / Gravitino / 自建治理层 |
| Lineage | OpenLineage / DataHub / 商业治理产品 |
| 业务字典/文档 | DataHub / Collibra / Alation |
| 数据质量 | Great Expectations / Soda |
| 自动压缩/表维护 | Snowflake Open Catalog 内置 / S3 Tables / 自建 Airflow |
| 企业级审计/合规 | 自己从 access log 聚合 |
| 高级权限（行级过滤/列级 mask） | Polaris 1.3 只到 table/Namespace 粒度；细粒度要 Databricks UC 商业或上层服务 |

结论：Polaris 适合**已有完整治理栈的团队**——它是干净的"表协议地基"，上面要自己拼。纯治理型团队直接上 Polaris + 其他栈，集成成本常被低估。

#### 3.5 Gravitino · 多源元数据联邦（[lakehouse-wiki__gravitino]）

**关键定位**：联邦层，不是新 Catalog。"桥接已有 Catalog 而非取代"。

**为什么采用 Gravitino**：大多数团队不是因为"联邦是理想架构"，而是因为**没法迁移**——已有 HMS 又有新 Polaris/UC，迁移预算不够；多云多 BU 各有 Catalog，组织阻力大；Data Mesh 设计就是多 Catalog。

**判断**：**从零起步，单 Catalog（Polaris / Nessie / UC / Glue）更简单清晰**。Gravitino 的价值不是"多 Catalog 是理想架构"，而是"当你不能迁移时给你统一治理"。

**架构**：上层引擎 (Spark/Trino/Flink/AI 框架) → Gravitino Server (统一 REST + Thrift) → 多个 Adapter（HMS / Iceberg REST / Paimon / Kafka / JDBC / Hudi / Fileset / Model）。

**统一命名空间**：`metalake.catalog.schema.table`，metalake 是租户隔离层。

**联邦的三个固有局限**：

1. **权限表达不对等**：HMS 无列级 mask，Glue 无行级 filter，Polaris 无 OAuth scope 等。Gravitino 的权限表达受"最低公分母"限制——表级 RBAC 可跨源统一；细粒度（列级 mask / 行级 filter）只在支持的后端生效，跨到 HMS 就退化或丢失。
2. **元数据一致性有同步延迟**：底层 Catalog 变更要传播到 Gravitino 才可见，秒到分钟级（看 adapter：HMS poll / Unity webhook）。不适合秒级 BI 仪表盘依赖最新 schema；治理/ETL 调度够用。
3. **无跨 Catalog 事务保证**：Gravitino 不是事务协调器。Spark join 两个后端的表最多"读一致"（各读各的 snapshot）；跨后端写无原子保证。跨表事务要 Nessie 或应用级 saga。

### 4. Iceberg REST Catalog 协议深挖（[lakehouse-wiki__iceberg-rest-catalog] + [iceberg-rest-catalog-openapi]）

**核心澄清**：REST Catalog 是协议（spec），不是产品。Polaris / Nessie / UC / Gravitino / Glue 都是实现（Glue 用自己的 API，不是 REST 实现）。

#### 4.1 端点概览（[iceberg-rest-catalog-openapi paths]）

| 类别 | 端点 | 用途 |
|---|---|---|
| Config | `GET /v1/config` | 客户端初始化、能力协商 |
| OAuth | `POST /v1/oauth/tokens` | 取 access token |
| Namespace | `GET/POST/DELETE /v1/{prefix}/namespaces` | 数据库级 CRUD |
| Table | `GET/POST/DELETE /v1/{prefix}/namespaces/{ns}/tables/{t}` | 表 CRUD |
| Rename | `POST /v1/{prefix}/tables/rename` | 重命名 |
| **Commit** | `POST /v1/{prefix}/namespaces/{ns}/tables/{t}` | 新元数据原子提交 |
| **Transaction** | `POST /v1/{prefix}/transactions/commit` | 多表事务 |
| View | `GET/POST/DELETE /v1/{prefix}/namespaces/{ns}/views/{v}` | 视图管理 |
| **Plan** | `POST /v1/{prefix}/namespaces/{ns}/tables/{t}/plan` | 服务端 scan planning |
| Plan fetch | `GET .../plan/{plan-id}` | 拉取 plan 结果（异步） |
| Plan cancel | `DELETE .../plan/{plan-id}` | 取消 plan |
| Tasks | `GET .../tables/{t}/tasks` | 拉 scan tasks |
| Register | `POST /v1/{prefix}/namespaces/{ns}/register` | 注册已有 metadata 文件 |
| **Credentials** | `GET .../tables/{t}/credentials` | 加载 vended credentials |
| Sign | `POST .../tables/{t}/sign` | 远程签名对象存储请求 |
| Metrics | `POST .../tables/{t}/metrics` | 上报查询 metrics |

#### 4.2 CAS（Compare-And-Swap）Commit 机制

Commit flow（[lakehouse-wiki__iceberg-rest-catalog §Commit Flow]）：

```
1. Client GET 读取当前 metadata
2. Server 返回 metadata v42 + base-location
3. Client 写新数据文件 + metadata v43 到对象存储
4. Client POST commit，requirements 字段声明 "current metadata 是 v42"
5. 满足 → 200 OK + 新 metadata v43
6. 已被提交 v43 → 409 Conflict (CommitFailedException)
   Client 重试或 rebase
```

**`requirements` 字段是 CAS 核心**——告诉服务端"我基于 v42 计算了这个变更，确保当前仍是 v42"。

`CommitTableRequest` schema（[iceberg-rest-catalog-openapi §CommitTableRequest]）：

```yaml
CommitTableRequest:
  required: [requirements, updates]
  properties:
    identifier:        # CommitTransactionRequest 时必须
      $ref: TableIdentifier
    requirements:      # CAS 条件
      type: array
      items: $ref: TableRequirement
    updates:           # 表 update 操作
      type: array
      items: $ref: TableUpdate
```

`CommitTransactionRequest`（多表事务）：

```yaml
CommitTransactionRequest:
  required: [table-changes]
  properties:
    table-changes:
      type: array
      items: $ref: CommitTableRequest   # 每个必须带 identifier
```

#### 4.3 Vended Credentials（短期 token 下发）

**机制**（[lakehouse-wiki__iceberg-rest-catalog §机制 1]）：

```
Client → REST Catalog (Bearer token)
Catalog 验 token + 决定授权范围
Catalog → AWS STS AssumeRole (限定到该表 S3 prefix)
返回短期 token (TTL ~15 min)
Client 用短期 token 直连 S3
```

**端点**：`GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials`，可带 `planId` 参数（关联服务端 scan planning 后的凭证范围）和 `referenced-by` 参数。

**好处**：

- 客户端不持有长期 S3 凭证
- 最小权限（每表独立 token）
- 每次数据访问有审计链
- 多租户隔离

**配置字段**：`storage-credentials` 在多个 response schema 里出现（LoadTableResponse / PlanTableScanResponse 等），是 vended credentials 的载体。

#### 4.4 Scan Planning（服务端下推）

**传统 Iceberg 读**：客户端下载 metadata.json → manifest list → 所有相关 manifest，自行做分区剪裁和 split 生成。大表单次元数据读取可达数十 MB。

**Scan Planning 端点**（spec 1.5+）：`POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan`，请求体 `PlanTableScanRequest` 包含 `snapshot-id` / `filter` / `case-sensitive` / `select-fields` 等。

响应三态（[iceberg-rest-catalog-openapi §planTableScan]）：

- **`completed`**：plan 完成，直接返回 file-scan-tasks + plan-tasks
- **`submitted`**：返回 `plan-id`，client 轮询 `fetchPlanningResult`
- **`failed`**：错误响应

异步 plan 还支持：

- `GET /plan/{plan-id}` 拉结果
- `DELETE /plan/{plan-id}` 取消（释放服务端资源）

**好处**：

- 客户端不下载元数据 → 移动/边缘场景可行
- 服务端可用 Bloom/额外索引做更精确剪裁
- 多租户元数据不完全暴露 → 安全收益
- 为 SaaS 形态湖仓铺路

**风险**：服务端成本上移；规划能力要扩容；client/server 升级不同步要优雅降级。

#### 4.5 OAuth2 + Vended Credentials 的分工

| 机制 | 目的 | 粒度 |
|---|---|---|
| OAuth2 | 认证（"你是谁"） | 客户端身份，每次 API 调用 |
| Vended Credentials | 授权到存储（"哪些 S3 对象可访问"） | 每表/每次读，STS 短期 token |

端到端：Client → IdP (OIDC) → access_token (JWT) → REST Catalog (Bearer) → 验 token + 授权范围 → AWS STS AssumeRole → 短期凭证 → Client → S3 直读。

#### 4.6 REST 兼容矩阵（2026-Q2，[lakehouse-wiki__iceberg-rest-catalog §机制 5]）

| 能力 | Polaris | UC OSS | Nessie | Gravitino |
|---|---|---|---|---|
| Tables CRUD | ✅ | ✅ | ✅ | ✅ |
| Namespaces | ✅ | ✅ | ✅ | ✅ |
| Views | ✅ | 部分 | ✅ | 部分 |
| Branches/Tags | ✅ | 部分 | ✅ (+Nessie 跨表分支) | 取决底层 |
| Multi-table Transaction | 部分 | ❌ | ✅ 原生 | ❌ |
| Vended Credentials | ✅ SigV4 v1.3 | 部分 | 部分 | 取决底层 |
| Scan Planning | 2026 roadmap | ❌ | ❌ | ❌ |
| OAuth2 | ✅ | ✅ | ✅ | ✅ |

AWS Glue **不是** Iceberg REST 实现——用自己的 API。

#### 4.7 性能数字（[lakehouse-wiki__iceberg-rest-catalog §5]）

| 操作 | 典型延迟 |
|---|---|
| Load Table | 5-30ms |
| Commit (CAS 成功) | 10-100ms |
| Commit (冲突重试) | 每次尝试 +数十 ms |
| Namespace list | < 10ms |
| QPS（单 REST 节点） | 1k-5k |
| 元数据 DB 规模 | 10k+ tables 健康 |

### 5. Catalog 选型决策树（综合 [lakehouse-wiki__catalog-strategy §3] + [lakehouse-wiki__catalog-landscape §决策树]）

```
1. 大量 HMS 存量?
   └─ 是 → Iceberg REST Catalog (Polaris/UC OSS) 包裹 HMS, 逐步迁移
2. 主负载是 AI/ML + 向量 + 模型管理?
   └─ 是 → Unity Catalog (OSS 或商业版)
3. 强调数据 Git-flow · 分支发布 · 审计?
   └─ 是 → Nessie + 外接治理
4. 想要最"纯净" Iceberg 协议 · 自己加治理?
   └─ 是 → Polaris
5. 多个元数据源 (多 HMS / 多集群 / 多外部仓库)?
   └─ 是 → Gravitino 作为中间层联邦
```

**反向排除**：

- 2026 年新项目不应以 HMS 为主，只作为兼容层
- 没有 Databricks 预算且只需纯 Iceberg → UC OSS 可能太重 → Polaris
- 多模资产（向量/模型）是主需求 → Nessie 能力有限
- 需要一等 Model/Vector 支持 → Polaris 目前不覆盖 → UC
- 需要跨云部署 → AWS Glue 锁定太强

### 6. 迁移路径（[lakehouse-wiki__catalog-strategy §7]）

> 千万不要"一次性迁移全部"

- **Phase 1 (0-3 月)**：新负载接新 Catalog（Polaris / UC OSS）；旧负载保留 HMS
- **Phase 2 (3-12 月)**：按业务线优先级迁移；权限模型映射；血缘补充
- **Phase 3 (12+ 月)**：HMS 降级为只读归档；新写入全走新 Catalog；审计合规原生实现

**三大迁移坑**：

1. **权限映射痛**：HMS GRANT 表和 UC/Polaris RBAC 模型不等价 → 提前盘点 GRANT 表
2. **扩展字段对齐**：自定义元数据字段升级 Iceberg 协议时冲突 → 不要造字段，用官方扩展点
3. **Catalog 本身单点**：HA/backup/recovery 应遵循数据库级标准

## 陷阱与边界

1. **OSS vs 商业版混淆**（[lakehouse-wiki__polaris §Key Distinction] + [lakehouse-wiki__unity-catalog §Key Distinction]）：UC OSS 和 Databricks UC 商业版同名能力差距巨大；Polaris OSS 和 Snowflake Open Catalog 也是。**最危险的误读**是把商业版的 AI 治理/列级 lineage/多模资产能力当成 OSS 能力。
2. **Polaris "纯净"= 能力外包**：选 Polaris 时低估了 lineage / 行级过滤 / 多模资产的补齐成本。已有完整治理栈的团队才适合 Polaris，纯治理型团队直接上 Polaris + 其他栈，集成成本常被低估。
3. **Gravitino 当成迁移工具**：联邦不是迁移，数据还在原 Catalog；原目录坏了 Gravitino 救不了。权限策略在 Gravitino 层声明但底层不支持 → 实际未执行。
4. **Nessie GC 和 Iceberg expire_snapshots 同时跑**：最常见 Nessie 生产事故——前者还引用的 snapshot 被后者清掉，查询报"snapshot not found"。Nessie 栈下只用 Nessie GC 单一清理路径。
5. **Nessie 跨表原子性边界**：只对"通过 Nessie Catalog 的写入"生效；绕过 Nessie 直接写 S3 不参与；多引擎混用同一表时 Nessie 只看到一部分。生产必须确保所有写都过 Nessie。
6. **REST Catalog commit 无限重试**：高冲突率 + 简单重试 → CPU 峰值。应该 exponential backoff + rebase，服务端 30s 超时。
7. **Vended Credentials 不配置**：给客户端长期 S3 Key → 权限泄漏。OAuth2 + Vended Credentials 是分工：前者认证，后者授权到存储，缺一不可。
8. **元数据 DB 单点**：REST Service 多副本但 Postgres/MySQL 不 HA → 单点故障。Postgres 主从 + 定时备份是最低要求。
9. **协议版本不匹配**：客户端新协议、服务端旧 → 必须先调 `/v1/config` 协商。
10. **跨 Catalog 读依赖协议一致**：A Catalog 建的表 B Catalog 能读，前提两边都实现 Iceberg REST。Glue 用自己 API 不是 REST 实现，跨 Catalog 互操作有额外工作。
11. **Scan Planning 服务端成本**：plan 端点把元数据读取从客户端搬到服务端，省了客户端带宽但服务端要扩容；客户端 / 服务端升级不同步要优雅降级设计。
12. **UC OSS 当成"多模 Polaris"**：UC 概念强但"OSS 落地摩擦高"——更接近"Databricks 平台治理入口的开源片段"。中立团队谨慎。
13. **Catalog 单点 Catalog 自身瓶颈**：一体化后所有访问过 Catalog，commit 吞吐成为关键指标。预估 commit QPS 上限，必要时按业务线拆 Catalog。

## 参考文献

- [1] [lakehouse-wiki] Catalog · 策略 · 选型决策树. `/wikis/lakehouse-wiki__catalog-strategy.md`
- [2] [lakehouse-wiki] Catalog 全景对比. `/wikis/lakehouse-wiki__catalog-landscape.md`
- [3] [lakehouse-wiki] Iceberg REST Catalog · 跨引擎元数据协议. `/wikis/lakehouse-wiki__iceberg-rest-catalog.md`
- [4] [lakehouse-wiki] Apache Polaris. `/wikis/lakehouse-wiki__polaris.md`
- [5] [lakehouse-wiki] Unity Catalog · 模态数据 + AI 资产统一目录. `/wikis/lakehouse-wiki__unity-catalog.md`
- [6] [lakehouse-wiki] Project Nessie · Git-like Lakehouse Catalog. `/wikis/lakehouse-wiki__nessie.md`
- [7] [lakehouse-wiki] Apache Gravitino · 多源元数据联邦. `/wikis/lakehouse-wiki__gravitino.md`
- [8] Apache Iceberg. *REST Catalog API OpenAPI*. `/specs/iceberg/apache-iceberg__rest-catalog-openapi.yaml`
- [9] Apache Polaris. *Catalog OpenAPI*. `/specs/polaris/apache-polaris__catalog-openapi.yaml`
- [10] Unity Catalog. *OpenAPI*. `/specs/unity-catalog/unitycatalog__openapi-all.yaml`
- [11] Project Nessie. *Spec*. `/specs/nessie/projectnessie__spec.html`

<div style="page-break-after: always;"></div>

# Module 12 · Lake + Vector 三范式融合

> Part V Catalog 与治理层 · 第 2 讲
> 来源：[lakehouse-wiki__lake-plus-vector] · [lakehouse-wiki__multimodal-retrieval-patterns] · [lakehouse-wiki__multimodal-embedding] · [lakehouse-wiki__retrieval-granularity]

## Why · 一体化的真正动机

BI 和 AI 跑在两套系统上是过去十年的默认——BI 在数仓 / 湖仓，AI 在独立向量 DB + ML 平台。但随着 AI 工作流越来越多地触及湖里原始数据，两套世界之间的 ETL shuttling 成了最大摩擦点（[lakehouse-wiki__lake-plus-vector §Why Integration]）。三个具体痛点：

1. **原始文档在湖里，embedding 在独立向量 DB**——双写 + 一致性风险。文档改了，embedding 没同步；embedding 模型升级，旧索引还在用旧版本。
2. **AI 模型要训练数据，这些数据已经在湖里**——为什么要从独立 DB 路由一遍？
3. **RAG 语料是 BI 事实表的一部分**——跨系统检索 + join 才能回答一个业务问题。

Lake + Vector 的命题：**不要搬数据——让湖支持向量就地检索**（[lakehouse-wiki__lake-plus-vector §Why Integration]）。本讲拆解三种落地范式、对比优劣、给出团队主张的过渡路径。

## How · 三范式、对比、新能力、陷阱

### 1. 三种落地范式

#### 范式 A · 向量沉入湖表（Iceberg + Puffin）

> [lakehouse-wiki__lake-plus-vector §Paradigm A]

Iceberg 把辅助索引（包括 HNSW / IVF-PQ 向量索引）放进 Puffin sidecar 文件，与 Parquet 数据文件同 location，由同一个 Manifest 引用。能理解 Puffin blob 的引擎直接做 ANN，不需要独立向量服务。

```
┌─────────────────────── Snapshot ───────────────────────┐
│   ┌───────────────── Manifest ──────────────────┐      │
│   │  data_files: [Parquet, Parquet, ...]         │      │
│   │  puffin_blobs: [HNSW/IVF-PQ index blob]      │      │
│   └──────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────┘
                  ↑
       Query Engine (Spark/Trino + Puffin reader)
```

- **Pros**：保留 Iceberg 生态（所有引擎可读）；索引和数据在同一表内共同演进；commit 事务化
- **Status**：Puffin 容器标准稳定；**向量索引 blob 类型社区推进中**（v3 spec 未正式纳入）。Module 9 详述。
- **典型场景**：Iceberg 事实表 + 向量规模 ≤ 千万 + 想要最少系统数；Puffin 工具链"相对新"可接受；向量查询 QPS 不极端

#### 范式 B · 多模原生湖表（Lance / LanceDB）

> [lakehouse-wiki__lake-plus-vector §Paradigm B]

Lance 从零设计为"多模态 + 向量 + 随机访问"——数据、向量索引、版本元数据统一在同一组 Fragments 内。LanceDB 作为嵌入式库直接打开对象存储；Spark / Ray 可读同一份 Fragments 做批处理和训练。

```
┌──────────────────── Object Storage ────────────────────┐
│   ┌──────────── Lance Fragments ──────────────┐        │
│   │  data + vector_index (integrated)         │        │
│   │  version metadata (time-travel native)    │        │
│   └───────────────────────────────────────────┘        │
│       ↑                            ↑                    │
│   LanceDB (embedded)          Spark / Python reader    │
└─────────────────────────────────────────────────────────┘
```

- **Pros**：原生为向量 + ML 训练设计；支持随机访问、向量索引、zero-copy 更新；多模态资产是 first-class 公民（image/text/audio 同表）
- **Cost**：生态比 Parquet 新
- **典型场景**：多模态资产多 + 训练任务重 + 向量规模 100M+；团队能接受 Lance 的新生态；有 Lance 格式运维能力

#### 范式 C · 独立向量 DB + 统一 Catalog

> [lakehouse-wiki__lake-plus-vector §Paradigm C]

保留 Milvus / Qdrant 作为向量层（强在规模 + 高 QPS），但用 Unity / Polaris / Gravitino 统一 Catalog，把 Iceberg 表和向量 Collection 纳入同一个治理视图（权限、血缘、发现）。

```
┌──── Unity / Polaris / Gravitino Catalog ────┐
│   catalog.schema.table       (Iceberg)       │
│   catalog.schema.vector_idx  (Milvus/Qdrant) │
│   catalog.schema.model       (MLflow)        │
└──────────────────────────────────────────────┘
        ↑                          ↑
   BI Engine                  AI Application
```

- **Pros**：继续用成熟向量 DB 能力（分布式、高 QPS、GPU 索引）
- **Cost**：仍是两套存储系统；Catalog 只"对齐"它们
- **典型场景**：已在跑 Milvus/Qdrant + 大规模 + 不想换；现存向量 DB + 新 Catalog 可共存；治理层升级比物理迁移更经济

### 2. 三范式对比表

| 维度 | A · Puffin blob | B · Lance 原生 | C · 独立 DB + Catalog |
|---|---|---|---|
| 数据存储 | Parquet + Puffin sidecar | Lance Fragments | Iceberg + Milvus/Qdrant |
| 索引地位 | Puffin blob（事务化） | first-class（同 fragment） | 独立系统（外部引用） |
| 多模态资产 | 弱（向量只是 blob） | 强（image/text/audio 同表） | 中（Catalog 联邦） |
| 治理 | Iceberg 同源 | Lance 同源 | Catalog 统一视图 |
| 引擎生态 | 所有 Iceberg 引擎 | Lance reader（Spark/Trino/DuckDB 适配中） | 各引擎独立 |
| 一致性 | snapshot 隔离 | Lance 快照 | 最终一致（双写） |
| 增量写入 | 重写 blob | zero-copy 更新 | 向量 DB 异步同步 |
| 运维复杂度 | 低（无新系统） | 中（Lance 格式） | 高（向量 DB + Catalog） |
| 适用规模 | ≤ 千万 | 千万-亿 | 亿-十亿+ |
| 状态 | v3 spec 未纳入向量 blob | Lance 格式 2024+ 成熟 | 生产可用 |

### 3. 决策框架（[lakehouse-wiki__lake-plus-vector §Decision Framework]）

| 你的情况 | 推荐范式 | 前提假设 |
|---|---|---|
| Iceberg 事实表 + 向量 ≤ 千万 + 想最少系统 | **A (Puffin)** | Iceberg 生态已部署；Puffin 工具链"相对新"可接受；向量 QPS 不极端 |
| 多模态资产多 + 训练任务重 + 向量 100M+ | **B (Lance/LanceDB)** | 团队能接受 Lance 新生态；有 Lance 格式运维能力 |
| 已在跑 Milvus/Qdrant + 大规模 + 不想换 | **C (Catalog 统一)** | 现存向量 DB + 新 Catalog 可共存；治理层升级比物理迁移经济 |

**三范式不互斥**——一家公司可以 A + C 共存（高频小向量表用 Puffin；大规模多模态向量用独立 DB；通过 Unity/Polaris 统一注册）。

### 4. 团队主张（[lakehouse-wiki__lake-plus-vector §Decision Framework]）

> 这是团队主张，不同意的人可以只采用客观的三范式分析

针对"BI + AI 共存 + 多模态为主线"的中大型团队：

- **短期稳态（L1-L2）**：范式 **C**（Iceberg + LanceDB/Milvus 独立 + Unity Catalog/Polaris 统一）
- **长期目标（L2-L3）**：范式 **B**（Lance 作为多模态主向量，依据 ADR-0003）
- **过渡路径**：**C → B**（治理统一先行，物理整合在后）

**理由**：直接跳 B 的风险是 Lance 生态尚未完全成熟（Spark/Trino/DuckDB 适配仍在扩展）；先 C 把治理统一掉，等 Lance 格式被更多引擎原生支持后再物理迁移，业务感知最小。纯 BI / 纯 LLM / 纯经典 ML 团队不需要遵循这个建议。

### 5. 一体化带来的新能力（[lakehouse-wiki__lake-plus-vector §New Capabilities]）

#### 5.1 跨模 join

SQL `JOIN ON vector_distance` 让向量检索和结构化表 join 同一句：

```sql
SELECT i.asset_id, i.caption, d.title, vector_distance(i.clip_vec, ?) AS sim
FROM images i
JOIN docs d ON i.asset_id = d.cover_image_id
WHERE i.kind = 'photo' AND d.visa_status = 'public'
ORDER BY sim DESC
LIMIT 10;
```

意义：BI 工具（Superset / Tableau）可以直接做"以图搜图 + 关联文档"的报表，不用专门起一个向量服务。

#### 5.2 Time-travel RAG

"用上周语料回答问题"——回归测试 RAG 系统时，语料快照固定才能做可复现评估。Iceberg / Lance 都有原生 time-travel，Catalog 一致后 RAG 引擎可以直接指定 snapshot-id 取当时语料 + 当时索引。

#### 5.3 单一权限模型

Unity / Polaris 管 1 套 ACL，向量表也受益。一条 `GRANT SELECT ON prod_ai.recommender.item_embedding TO recall_team` 同时管 Iceberg 表和 Milvus Collection（通过 Catalog 同步）。不再"在向量 DB 里重建 user_id/权限/分类"——那是 Module 10 反复提到的反模式。

#### 5.4 流批统一 embedding 刷新

Paimon changelog → 新 embedding → 自动索引重建。一体化后，CDC 流进来的新文档触发 embedding 计算并自动重建 Puffin blob 或 Lance fragment，无需独立的 ETL pipeline。

### 6. 多模态场景的检索架构（[lakehouse-wiki__multimodal-retrieval-patterns]）

一体化后，多模态检索的 6 种架构 pattern 落到湖上：

| Pattern | 描述 | 落地建议 |
|---|---|---|
| A · 同模检索 | 单模态单 embedding 单 ANN | 文本 RAG（BGE→HNSW）默认 |
| B · 跨模文搜图 | 文本 embedding 查图像空间（CLIP 式） | "sunset on beach"→海滩图片 |
| C · 多模统一空间 | 所有模态映射到同一空间（ImageBind） | 研究级，非生产默认 |
| D · 模态分区多路召回 | 每模态独立 ANN + 融合 | **生产默认** |
| E · ColBERT/ColPali 多向量 | 每对象多向量 + late interaction | 精度最高，成本最高 |
| F · 多阶段 rerank | 粗召回 → modality-aware rerank | 所有 pattern 的通用增强 |

**5 种融合策略**：

1. **RRF**（Reciprocal Rank Fusion）：`score(d) = Σ 1/(k + rank_s(d))`，无参数，跨模态稳健，**默认选择**
2. **Weighted Sum**：`α·text + β·image + γ·audio`，需归一化，上限更高但要调参
3. **Score Normalization**：Min-Max / Z-score，异质 ANN 输出必做
4. **Query-Aware Fusion**：检测 query 模态动态调权重
5. **Rerank Fusion**：所有路 → Cross-Encoder，质量最高延迟最大

**关键失败模式**：

- **Pattern B 失败**：CLIP 文本侧太强，"cat on beach" 返回任何 beach 图，猫在哪不知道。对策：视觉细粒度模型 + rerank
- **Pattern C 失败**：image↔text 对齐成熟，image↔audio 弱一个数量级。ImageBind 系列在非图文对齐上不可靠。对策：Pattern D 分模态独立模型
- **Pattern D 失败**：模态召回不平衡——文本路返回 Top-10 全文本，图像路 0 张。原因：score 尺度不同，文本路 dominate。对策：归一化 + RRF + per-modality quota
- **Pattern E 失败**：每对象 10-100× 向量数，索引爆。对策：仅用于高价值场景
- **Pattern F 失败**：Cross-Encoder / VLM rerank 每 query 加 50-500ms，实时高 QPS 场景不行。对策：限候选数 + 小 rerank 模型

### 7. 多模态 embedding 的工程契约（[lakehouse-wiki__multimodal-embedding]）

**核心澄清**：CLIP/SigLIP/ImageBind 让多模态共享空间看起来容易，但生产检索必须认清：

- 跨模态对齐质量不均——image-text 对齐 ≠ image-audio 对齐（差一个数量级）
- 统一空间内距离可比性弱语义——相似度值可能不反映人类直觉
- 生产通常用**多 embedding 列**（CLIP + BGE + CLAP 各一列）+ Pattern D 多路召回
- 统一空间是探索方向，**不是生产默认**

**多 embedding 列的湖表典型布局**：

```sql
CREATE TABLE multimodal_assets (
  asset_id     BIGINT,
  kind         STRING,                  -- image / video / audio / text
  raw_path     STRING,
  caption      STRING,
  tags         ARRAY<STRING>,
  clip_vec     VECTOR<FLOAT, 512>,      -- CLIP 多模态空间，跨模召回
  text_vec     VECTOR<FLOAT, 1024>,     -- BGE/Jina 长文本，精确文本语义
  audio_vec    VECTOR<FLOAT, 512>,      -- CLAP 音频空间
  ocr_text     STRING,                  -- OCR 走 BM25/text 路径
  embedding_model_version STRING,       -- 必要，便于升级
  ocr_model_version       STRING,
  ts           TIMESTAMP
) USING iceberg
PARTITIONED BY (kind, bucket(16, asset_id));
```

**关键点**：多 embedding 列 + model version 字段是生产默认，不是"一个 clip_vec 列搞定一切"。

**预处理一致性**（最常见生产坑）：

| 维度 | 错误 | 正确 |
|---|---|---|
| 图像分辨率 | 训练 224×224，推理 512×512 | 用 model preprocess 的 resize |
| 归一化 mean/std | ImageNet 归一化用在 OpenAI 模型 | 用 CLIPProcessor 等配套 |
| Tokenizer | HuggingFace 默认 vs CLIP tokenizer | 用 model 配套 |
| EXIF 旋转 | 手机竖拍当横拍 | ImageOps.exif_transpose |
| 色彩空间 | CMYK/灰度当 RGB | 统一转 RGB |
| GIF/动图 | 默认取首帧 | 按业务：首帧 / 中帧 / 多帧聚合 |

**长文本限制**：CLIP 文本侧只支持 77 token，长文必须 chunk 或用长文本 embedding 模型。建议文本用 BGE/Jina 独立列 + 图像用 CLIP 独立列，**不要硬塞长文本进 CLIP 文本侧**。

### 8. 检索粒度是第一性问题（[lakehouse-wiki__retrieval-granularity]）

> "检索什么单位比选 HNSW 还是 IVF 更重要"——粒度错了，任何 ANN 索引都救不了

**粒度 × 模态矩阵**：

| 模态 | 可选粒度 |
|---|---|
| 文本 | 文档 / 章节 / 段落 / 句子 / token |
| 图像 | 整图 / Patch grid (14×14) / ROI（检测后） |
| 视频 | 整段 / 镜头 / 关键帧 / 帧 / 时段 (10s) |
| 音频 | 整段 / 说话人段 / 句子（ASR）/ 时段 |
| 文档（PDF/PPT） | 文件 / 页 / Block（版面）/ 图文对 / 表格 |

**决策三角**：粗粒度（recall 难定位 + 索引小 + rerank 便宜）vs 细粒度（recall 精确 + 索引大 + rerank 贵）。

**两个生产范式**：

- **范式 A · 粗粒度 + rerank 精修**：整文档/整视频级索引 → 粗召回 Top-100 → rerank/LLM 二阶段定位。适用：索引预算紧 + 两阶段成本可接受
- **范式 B · 细粒度 + 高质量召回**：段落/镜头/帧级索引 → 直接召回 Top-10 → 返回精确片段 + 原对象 ID。适用：质量要求极高 + 索引预算充足

**业务对齐原则**：粒度必须对齐用户提问形式。"哪一页有发票"→ 页级；"哪个段落说 X"→ 段落级；"哪一帧出现 X"→ 帧级。粒度错配 = UI 显示混乱 + 业务抱怨。

**迁移成本**：粒度是硬设计——索引建好后改粒度 = 重新切分 + 重新算 embedding + 重建索引。亿级 embedding 重算可能要 GPU-month 级资源。**上线前用 Golden Set 测不同粒度**，别等上线后才发现错了。

### 9. 范式 B 的 Lance 工程化优势

回到 Lake + Vector 主线，范式 B 之所以是长期目标，是因为 Lance 在多模态上的工程化优势：

1. **多模态 first-class**：image/text/audio 同表，不像 Parquet 要把向量当 binary 列
2. **zero-copy 更新**：fragment 级零拷贝，CRUD 不必重写整文件
3. **原生 time-travel**：版本元数据和 fragment 同源，RAG time-travel 自然落地
4. **随机访问**：ML 训练时随机采样 row，Parquet 要全文件 scan，Lance 直接跳到目标 row
5. **索引 + 数据同 location**：查询不必跨系统，单引擎搞定

代价：Lance 生态比 Parquet 新（Spark / Trino / DuckDB 适配仍在扩展）；分布式能力仍在补；高频 upsert 不如 Qdrant/Milvus。

## 陷阱与边界

1. **过早一体化**（[lakehouse-wiki__lake-plus-vector §Pitfalls]）：向量规模小、场景简单时，独立向量 DB + 批同步就够。"一体化"不是越大越好，要看业务负载。
2. **Catalog 成新瓶颈**：一体化后所有访问过 Catalog，commit 吞吐成为关键。预估 commit QPS 上限，必要时按业务线拆 Catalog。Module 11 详述。
3. **版本协议漂移**（[lakehouse-wiki__lake-plus-vector §Pitfalls]）：Lance / Puffin / Iceberg Vector 支持协议都在演进，升级路径要密切监控。范式 A + C 共存时尤其要注意 Puffin blob 类型未进 v3 spec 的状态。
4. **ImageBind 当生产**（[lakehouse-wiki__multimodal-embedding §不要尝试]）：研究级，非图文对齐太弱，生产风险高。
5. **单 CLIP 列包打天下**：CLIP 文本侧 dominate，视觉细节丢失；多模态生产默认是多 embedding 列 + Pattern D 多路召回。
6. **Pattern D 不做 score normalization**：一路 dominate 整个融合结果；RRF 或归一化必做。
7. **CLIP 文本侧硬塞长文**：77 token 上限，长文必须 chunk 或换长文本模型。
8. **Matryoshka 截断不重新归一化**：截断后向量模长变了，cosine 距离全错（Module 10 已述）。
9. **粒度迁移被低估**：粒度是硬设计，上线后发现错要重算 embedding 重建索引；上线前用 Golden Set 测。
10. **业务对齐被忽视**：用户问"哪一页"你按"段落"索引，UI 显示混乱；粒度必须对齐用户提问形式。
11. **embedding 版本不管理**：模型升级 → 索引要重建 → 业务要双写 → 切流量。embedding_model_version 字段是必备，不是可选。
12. **预处理不一致**：训练 224×224 / 推理 512×512；ImageNet 归一化用在 OpenAI 模型——一个错误全链路偏。生产 pipeline 加抽样校验：100 张图的预处理结果和参考实现比对，确保完全一致。
13. **数据 double write 没对账**（[lakehouse-wiki__vector-database §8 陷阱]）：湖 + 向量库双写经常漂移；最好让向量库以湖为源（增量同步），而不是各自独立写入。
14. **跳过 B 直接到 B 的风险**：Lance 生态未完全成熟（Spark/Trino/DuckDB 适配中）；先 C 后 B 是更稳的过渡，业务感知最小。

## 参考文献

- [1] [lakehouse-wiki] Lake + Vector 融合架构 · 三范式对比. `/wikis/lakehouse-wiki__lake-plus-vector.md`
- [2] [lakehouse-wiki] Multimodal Retrieval Architecture Patterns. `/wikis/lakehouse-wiki__multimodal-retrieval-patterns.md`
- [3] [lakehouse-wiki] Multimodal Embedding · 原理 + 失败模式 + 边界. `/wikis/lakehouse-wiki__multimodal-embedding.md`
- [4] [lakehouse-wiki] Retrieval Unit / Chunking Granularity · 检索粒度. `/wikis/lakehouse-wiki__retrieval-granularity.md`
- [5] [lakehouse-wiki] Vector Database · 向量数据库. `/wikis/lakehouse-wiki__vector-database.md`
- [6] [lakehouse-wiki] Catalog 策略 · 选型决策树. `/wikis/lakehouse-wiki__catalog-strategy.md` (Module 11 联动)
- [7] *The Composable Data Stack* (a16z / Databricks blogs)
- [8] Iceberg Vector Search proposal (community discussion)
- [9] LanceDB blog "Why we built Lance"

<div style="page-break-after: always;"></div>

# Module 13 · 批查询与流计算引擎

> Part VI · 计算与查询引擎层 · 第一讲
> 上承 Module 6/7/8（表格式）与 Module 11/12（Catalog），下接 Module 14（OLAP 加速与 Lakebase）

## 开篇 Why

表格式（Iceberg / Paimon / Lance）只是数据"如何躺在对象存储上"的契约。真正回答用户 SQL、把"一堆 Parquet 文件"变成"一个可查询的关系"的，是计算与查询引擎层。这层在 AI 数据湖生态中扮演两个不可替代的角色：

1. **把协议翻译成执行计划**：表格式规范只规定了 manifest / snapshot / deletion vector 的语义，是否下推、是否做谓词裁剪、是否用 row-group 统计、是否走列裁，全靠引擎实现。同一份 Iceberg 表，Spark、Trino、DuckDB 的扫描代价可以差一个数量级。
2. **连接流与批的语义桥梁**：CDC 入湖、增量计算、回填 ETL、ML 训练数据快照——这些工作流天然要求"同一份数据"既能流读也能批读。引擎如何对接表格式的 snapshot / changelog，决定了"流批统一"是真统一还是仅是 PPT。

资深架构师在本层关注的不是"哪个引擎跑得快"，而是三件事：**引擎与表格式的耦合面在哪、流批统一走哪条路径、什么时候应该让引擎下台让 OLAP 加速器或 Lakebase 接手**。本讲按"每个引擎一节"展开——批侧 Spark / Trino / DuckDB / DuckLake，流侧 Flink / Fluss / Kafka-Redpanda——每节统一按"定位 → 架构图 → 执行模型 → 优化器/容错 → 湖表集成面"五维展开；末尾用流批统一三路径与选型矩阵收束。

## 主体 How

### 零 · 演进史：从批到流到流批统一

要理解为什么数据湖需要"批"和"流"两类引擎，必须把它们放回历史脉络——每一类技术都是被具体业务问题"逼"出来的，不是工程师在白板上画出来的。本节按时间顺序还原"业务诉求 → 技术响应 → 留下的新问题"的链条，最后用一张跨模式对比表收束。

#### 0.1 第一阶段（2000s）· 批处理的诞生：MapReduce 与"夜间跑批"

**业务场景**：2004 年前后，Google 每天要在数十 TB 的网页索引数据上跑 PageRank、倒排索引构建、日志分析。当时的解决方案是大型机 + 商业 OLAP 数据库（Teradata / Oracle），但成本高、扩展性差，无法承载 Web 规模数据。Google 在 2004 年 OSDI 发表 MapReduce 论文，把"分布式数据处理"简化为 `map` + `shuffle` + `reduce` 三步原语，配合 GFS（2003）和 Bigtable（2006）构成"三件套"。

**MapReduce 解决的核心问题**：

- **故障常态化下的容错**：在数千台廉价机器上跑几小时作业，磁盘坏、机器宕是常态。MapReduce 把任务切成多个 map task + reduce task，每个 task 失败可独立重试，不让整个作业从头跑。
- **顺序外存访问**：数据从 GFS 流式读入 map，map 输出落到本地磁盘，shuffle 拉到 reduce 端再落盘——全程顺序 I/O，避免随机访问拖累廉价磁盘。
- **开发者门槛降低**：业务只需写 map 与 reduce 函数，框架管并行、容错、shuffle——把"分布式编程"从 PhD 工作变成"写两个函数"。

**Hadoop（2006）** 把 MapReduce 开源化，Yahoo / Facebook / LinkedIn 跟进。这一代的核心范式：**"数据先落盘 → 夜间跑批 → 次日见结果"**，即 T+1 模型。

**T+1 模型留下的痛点**（催生下一代的种子）：

1. **延迟太长**：业务方早上 9 点看到的报表是昨晚 23 点跑完的数据——中间有 10 小时以上的滞后。运营、风控、广告投放等场景对"今天的事"完全瞎眼。
2. **写 MapReduce 太痛苦**：业务方想要的是 SQL，但 MapReduce 是 Java API。每写一个聚合都要 200 行 Java。Hive（2008）应运而生——把 SQL 翻译成 MapReduce DAG，但底层仍是批。
3. **中间结果落盘**：每个 MapReduce 作业之间用 HDFS 文件衔接。多步 ETL（读取 → 清洗 → 聚合 → join）每一步都写盘、读盘，I/O 浪费严重。10 步 ETL 可能 70% 的时间在写 / 读中间结果。
4. **机器学习 workload 不友好**：ML 训练需要多 epoch 反复读同一份数据，MapReduce 是"读一次 → 处理 → 写出"的单遍模型，每次 epoch 都重新从 HDFS 读，没有内存缓存。

#### 0.2 第二阶段（2010s 初）· Spark 与内存批处理

**业务场景**：2010 年前后，UC Berkeley AMPLab 在做机器学习研究时被 MapReduce 的"中间结果落盘"反复折磨——一个迭代算法跑一晚上，90% 时间在写 / 读 HDFS 中间文件。Spark 2012 年的 NSDI 论文（Zaharia 等）提出 **RDD（resilient distributed dataset）**——一个不可变、分布式、可重建的多集合，通过 lineage（血缘）实现容错，**关键差异是中间结果可以留在内存** `[usenix-nsdi__spark-rdd-zaharia-2012]`。

**Spark 解决的核心问题**：

- **中间结果内存化**：RDD 的 transformation 链形成 DAG，可以在内存里 pipeline 执行，不必每步落盘。迭代 ML workload 比 MapReduce 快 10-100×。
- **lineage 容错**：RDD 不可变 + 血缘链——某段 partition 丢失时，Driver 重放该 partition 的 transformation 重建，不需要像 MapReduce 那样靠任务重试 + 落盘副本来容错。
- **统一编程模型**：RDD 之上提供 DataFrame / Dataset / SQL / Streaming / MLlib / GraphX 一站式 API——业务不再需要 MapReduce + Storm + Mahout 三套栈。

**Spark 的演进补丁**（每一步都是被业务痛点催的）：

| 时间 | 补丁 | 解决的业务痛点 |
|---|---|---|
| 2015 (Spark 1.5) | **DataFrame + Catalyst 优化器** `[databricks__spark-sql-sigmod-2015]` | RDD API 对数据科学家门槛高、性能依赖用户手工调优；Catalyst 把 SQL / DataFrame 自动优化（谓词下推、列裁、join 重排），性能超过手写 RDD |
| 2016 (Spark 1.6) | **Whole-Stage Codegen** | Catalyst 生成的物理计划仍是"算子树"，每行经过多个虚函数调用，CPU 浪费严重；把整段算子融合成一段 JIT 字节码，向量化执行 |
| 2018 (Spark 2.4) | **Structured Streaming** | 之前的 DStream API 是基于 RDD 的微批，无法用 Catalyst 优化；Structured Streaming 把流视为"无界 DataFrame"，复用 Catalyst + 同一套 DataFrame API |
| 2020 (Spark 3.0) | **AQE (Adaptive Query Execution)** | Catalyst 是静态优化，依赖统计估算；run 时某 stage 跑完后，AQE 可根据实际统计动态调整后续 stage（合并小 partition、把 SMJ 改 broadcast、split skewed partition） |
| 2026 (Spark 4.1) | **Real-Time Mode (RTM) + Declarative Pipelines (SDP)** | Spark Streaming 微批延迟仍在秒级，无法对线 Flink；RTM 把延迟压到亚秒；SDP 让用户声明 streaming table + materialized view，引擎管依赖、checkpoint、重试 |

**Spark 仍留下的痛点**：

1. **微批本质**：Structured Streaming 仍是"trigger 到了把新数据当一次 batch 跑"——亚秒级响应做不到，且对 event-time + watermark + complex state 的支持弱。
2. **大 shuffle 性能**：Spark 的 sort-merge join 在 TB 级 join 时仍要落盘 shuffle，性能远不如专门优化的 MPP。
3. **交互式 BI 不友好**：Spark 起作业要几十秒启动时间，对"点一下 dashboard 1 秒返回"的 BI 场景过重。

#### 0.3 第三阶段（2010s 中）· 交互式 BI 与 MPP：Presto/Trino、Impala

**业务场景**：2010 年前后，Facebook 内部数据科学家用 Hive 跑查询，等几分钟到几十分钟才出结果——而交互式探索是"提一个问题、看结果、再提下一个"的循环，等 10 分钟就忘了上一个问题。Facebook 在 2012 年开发 Presto，2013 年开源。同期 Cloudera 开发 Impala（2012），Google 内部开发 Dremel（2006 论文） → PowerDrill → BigQuery。

**MPP 路径解决的核心问题**：

- **亚秒到几十秒级交互式响应**：MPP 架构（Coordinator + Worker + exchange）+ 向量化执行 + pipeline 调度，避免 Spark 那种"起作业几十秒"的开销。
- **跨源联邦查询**：`[facebook__presto-sql-on-everything-icde-2019]` 提出把"SQL on everything"作为 Presto 的核心定位——同一个 SQL 可以 join MySQL + Hive + Kafka + S3 文件，业务不需要 ETL 把数据先汇聚。
- **读为主、轻量级写入**：Trino 设计哲学是"读为主"——湖上的回填、合并还是 Spark 的事，Trino 只做查询。这是与 Spark 在职责上的明确分工。

**MPP 路径留下的痛点**：

1. **不适合大表写入**：Trino 写入能力有限，无法承担 ETL 重活。
2. **不擅长超大 join**：MPP 的 exchange 走网络，超大 join 仍会 OOM。
3. **没有流能力**：MPP 是查询引擎，不处理"持续到达的事件"。

#### 0.4 第四阶段（2010s 初）· 流处理诞生：从 Storm 到 Flink

**业务场景**：2010 年前后，三件事让"夜间跑批"在某些场景彻底失效：

1. **实时反作弊 / 风控**：Google AdWords、Facebook 广告、淘宝交易都需要在请求到来时即时判断"这是不是欺诈"——延迟 10 小时的批结果毫无价值，钱已经损失了。
2. **CDC（Change Data Capture）入湖**：业务系统的 OLTP 数据库（MySQL / Oracle）持续产生 binlog，如何把变更实时同步到数据湖？夜间跑批意味着"白天的变更要等到明天才进湖"，对运营不可接受。
3. **IoT / 监控**：传感器、日志、监控指标持续到达，要求实时检测异常。

**第一代流处理 · Apache Storm（2011，Twitter 开源）**：提供"at-least-once"语义 + 元组级处理，但**没有状态管理**——业务要在内存里手动维护状态，故障后状态丢失，业务逻辑和容错逻辑纠缠。这让 Storm 难以承担"有状态的流处理"（窗口聚合、CEP、join）。

**第二代流处理 · Spark Streaming（2013）的微批路线**：把流切成小段（每段 1 秒），每段当一次小 MapReduce 跑。优势是复用 Spark 栈、容错简单（每个微批就是一次 RDD）；劣势是延迟下界 = 微批间隔，无法做到亚秒级。

**第三代流处理 · Apache Flink（2014，从 Stratosphere 孵化）的 event-at-a-time 路线** `[deb__apache-flink-stream-batch-single-engine]` `[wikipedia__apache-flink]`：

Flink 解决的核心问题：

- **真正的 event-at-a-time**：每来一条事件就触发算子，端到端延迟毫秒级，不再受"批间隔"约束。
- **状态管理一等公民**：state backend（heap / RocksDB）+ keyed state + operator state——窗口聚合、join、CDC 都依赖状态。状态在 TaskManager 常驻，跨事件保留。
- **Chandy-Lamport 分布式快照算法**：异步周期性 snapshot 状态与源 offset，失败时回放，实现 exactly-once `[apache-flink__checkpointing]`。核心机制是 **barrier**——Coordinator 向 source 注入 barrier，barrier 随事件流流向下游，每个算子在 barrier 处对齐后做状态快照。所有算子的 snapshot 组成全局一致快照。
- **event-time + watermark**：处理乱序事件的根本机制——watermark 是一个单调递增的时间戳标记，告诉算子"小于该时间戳的事件不会再来了"，从而触发窗口聚合。这是 Flink 区别于 Spark 微批的关键能力。

**Flink 留下的痛点（与下一阶段的种子）**：

1. **批是流的"远亲"**：Flink 1.x 的 DataSet API 与 DataStream API 是两套独立 API，业务写批要换 API、换思维。
2. **状态后端运维复杂**：RocksDB state 在 TaskManager 本地磁盘，扩缩容要 redistribute state，运维门槛高。
3. **流批结果不一定一致**：同一逻辑用流跑和用批跑，由于 join / 聚合的语义差异，结果可能对不齐——这是数据团队反复踩的坑。

#### 0.5 第五阶段（2010s 末-2020s）· 流批统一与湖原生流存储

**业务场景**：数据团队在 2018 年前后普遍陷入"Lambda 架构"困境——同一个业务逻辑要写两遍：批层（Spark + Hive）跑历史全量、流层（Flink + Kafka）跑实时增量，结果在 serving 层 merge。问题：

1. **两套代码两套语义**：业务逻辑变更要同时改批和流，且两者语义不完全一致（窗口定义、join 时机、迟到数据处理）。
2. **历史回填与实时衔接难**：发现昨天流处理 bug，要重算昨天的数据——必须用批跑历史全量，再用流接续。衔接点的"快照对齐"是手工活。
3. **状态在流引擎本地，湖表格式不感知**：Flink 的 keyed state 在 TaskManager 本地磁盘，湖表格式（Iceberg / Paimon）只看到 sink 输出，看不到中间状态——一旦重启 / 升级，状态恢复要靠 savepoint，与湖的 snapshot 体系脱节。

**流批统一的三条路径**：

| 路径 | 流侧 | 批侧 | 契约 | 优点 | 局限 |
|---|---|---|---|---|---|
| **A. Paimon changelog → Iceberg snapshot** | Flink + Paimon | Spark / Trino + Iceberg | 通过 XTable 转换 | Paimon 流友好、Iceberg BI 友好 | 转换有延迟（分钟级） |
| **B. Flink + Iceberg v3 deletion vector** | Flink 直接写 Iceberg | Spark / Trino 读同一份 Iceberg | deletion vector 表达 row-level update | 真正"一份数据" | Flink 写 Iceberg row-level update 仍是新特性 |
| **C. Spark Structured Streaming + Iceberg** | Spark 微批写 Iceberg | Spark 批读同一份 Iceberg | snapshot + micro-batch | 单引擎栈简单 | micro-batch 延迟秒级 |

**湖原生流存储 · Fluss（2024）**：进一步把 broker（Kafka）、流处理 state backend（Flink）、湖冷存储（Paimon）折叠为单一底层——把"流到批"的衔接从外部链路变成内部机制，让数据从写入到可查的时间从分钟级压到秒级 `[apache-fluss__home]`。Flink 2.0（2024）引入 **Disaggregated State Management** `[vldb__disaggregated-state-management-flink-2]`，把 state 从 TaskManager 本地解耦到远端——解决扩缩容痛点。

#### 0.6 跨模式对比 · 五种执行模式的优劣矩阵

把演进史里的所有执行模式放在一起，按业务关心的维度对比：

```
                            响应延迟         吞吐量          状态/容错            生态成熟度          典型 workload
─────────────────────────────────────────────────────────────────────────────────────────────────────────────────
1. MapReduce 批            小时-天         极高            任务级重试           成熟（已退出主流）   历史 ETL、回填
2. Spark 批（RDD/DATA）    分钟-小时       极高            RDD lineage          极成熟              T+1 ETL、ML 训练
3. MPP 交互式（Trino）     亚秒-分钟       中              查询级（无状态）      成熟                BI 查询、联邦
4. 嵌入式（DuckDB）        毫秒-秒         低（单机）       进程内               成熟                本地探索、CI
5. 微批流（Spark SS）      秒-分钟         高              micro-batch + state  成熟                准实时 ETL、CDC 入湖
6. event-at-a-time（Flink）毫秒-秒        高              checkpoint + state   成熟                实时风控、CEP、CDC
─────────────────────────────────────────────────────────────────────────────────────────────────────────────────
```

各模式的根本权衡：

| 维度 | (1) MR 批 | (2) Spark 批 | (3) MPP | (4) DuckDB | (5) Spark 微批 | (6) Flink 流 |
|---|---|---|---|---|---|---|
| **数据边界** | 有界 | 有界 | 有界 | 有界 | 无界（按批切） | 无界 |
| **延迟下界** | 分钟 | 分钟 | 亚秒 | 毫秒 | trigger 间隔（秒级） | 毫秒 |
| **吞吐** | 高 | 极高 | 中 | 低 | 高 | 高 |
| **状态** | 无（落盘） | 中间结果内存 + lineage | 无 | 无（进程内） | 微批间维护 | 持续维护（keyed/operator） |
| **容错粒度** | task | partition | query | 进程 | 微批 | checkpoint |
| **运维复杂度** | 中 | 中 | 中 | 极低 | 中 | 高（state + checkpoint） |
| **典型场景** | 历史 ETL | T+1 ETL + ML | BI 联邦 | 本地探索 | 准实时 ETL | 实时风控 + CDC |
| **不擅长** | 实时 / ML 迭代 | 亚秒响应 | 大表写入 / 流 | 大规模分布式 | 亚秒 / 复杂 state | 大规模批扫描 / 简单 BI |

**从对比表能读出的三条选型规律**：

1. **延迟与吞吐是一对权衡**：Flink 流把延迟压到毫秒，但代价是状态运维 + checkpoint 调度；Spark 批吞吐极高但牺牲了延迟。架构师不要"既要又要"——亚秒响应的实时风控必须接受 Flink 运维成本，TB 级 ETL 必须接受分钟级延迟。
2. **状态是流处理的根本复杂度来源**：MapReduce / Trino / DuckDB 都没有"持续维护的状态"，所以运维简单；Flink / Spark SS 有状态，所以扩缩容、版本升级、checkpoint 调度都是工程负担。Fluss / Flink 2.0 解耦状态后端本质是在解决这个根本复杂度。
3. **没有"最好"的执行模式，只有"匹配"的执行模式**：典型湖仓会用 (2) Spark 跑 ETL 入 Iceberg、(3) Trino 提供 BI 查询、(4) DuckDB 让数据科学家本地探索、(6) Flink + Kafka 做 CDC 入湖——四种模式各管一段，靠湖表格式（Iceberg / Paimon）做契约衔接。表格式是契约，引擎是可替换的实现。

#### 0.7 流批统一的两个层次（选型时要看清）

"流批统一"在工业界有两层含义，必须分清——选型时常被混淆：

1. **API 统一**：同一套 API / SQL 既能跑批也能跑流（Flink DataStream + Table API、Spark DataFrame）。这是"开发体验"的统一——同一段代码两种跑法。
2. **执行统一**：同一个引擎用同一个执行模型跑批和流（Flink 2.0 DataSet 废弃后，批是 bounded stream 的特例）。这是"运行时"的统一——批和流走同一套算子、同一套调度、同一套容错。

Spark Structured Streaming 是"API 统一 + 执行不统一"——DataFrame API 一致，但 micro-batch 模型与批模型在调度细节上仍有差异；Flink 2.0 是"API 统一 + 执行统一"——批真的就是 bounded stream。架构师在选型时要看是哪一层统一，不要把 API 统一误读为执行统一。

---


### 一、批查询引擎：四个生态位

数据湖上的批查询引擎不是"哪个最好"，而是"四个生态位"——重型 ETL、联邦交互式 BI、嵌入式单节点加速、表格式即引擎的"无引擎"派。下表先给出定位，再逐个深挖。

| 引擎 | 生态位 | 进程模型 | 执行模型 | 与湖表格式集成 | 典型场景 |
|---|---|---|---|---|---|
| Spark | 重型 ETL / 大规模批 | Driver + Executor（多 JVM） | DAG / micro-batch / Catalyst | 原生 Iceberg / Delta / Hudi / Paimon / Lance | T+1 ETL、ML 训练读取、回填 |
| Trino / Presto | 联邦交互式 BI | Coordinator + Worker | MPP / exchange-based / 向量化 | Iceberg / Delta / Hudi / Hive connector | BI 交互查询、跨源联邦 |
| DuckDB | 嵌入式单节点 | 单进程嵌入式 | 向量化 / morsel-driven | Parquet / Iceberg / Delta extension | 数据科学家本地探索、CI 查询 |
| DuckLake | "无引擎派" | 借用任意 SQL DB 做 catalog | metadata 全部进 SQL DB | Parquet 文件 + SQL DB 元数据 | 单机湖仓、轻量元数据治理 |

#### 1.1 Spark · 重型 ETL 与 DAG 引擎

**定位**：批处理主力。Spark 起源于 UC Berkeley AMPLab 2009 年的项目，2013 年捐给 Apache 软件基金会，至今稳定版本为 4.1.x（2026-05-21 发布）`[wikipedia__apache-spark]`。Spark 在湖上的角色由三件事定义：Catalyst 优化器、Structured Streaming micro-batch、Spark Declarative Pipelines（SDP，4.1 引入）。

**进程模型**：Spark 应用以"Driver + Executor"多进程方式运行 `[apache-spark__cluster-overview]`：

```
┌──────────────────────────────────────────────────────────────┐
│                  Spark Driver (SparkContext)                  │
│   SQL / DataFrame ─► Catalyst ─► Optimized Plan ─► RDD DAG   │
│   DAGScheduler: 切 Stage ─► TaskScheduler: 派 Task            │
└────────────┬─────────────────────────────────────────────────┘
             │  stage 边界 = shuffle / 宽依赖
             ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│  Executor 1 (JVM)│  │  Executor 2 (JVM)│  │  Executor N (JVM)│
│  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────────┐  │
│  │ TaskThread │  │  │  │ TaskThread │  │  │  │ TaskThread │  │
│  │ TaskThread │  │  │  │ TaskThread │  │  │  │ TaskThread │  │
│  ├────────────┤  │  │  ├────────────┤  │  │  ├────────────┤  │
│  │ BlockMgr   │  │  │  │ BlockMgr   │  │  │  │ BlockMgr   │  │  ← cache / shuffle block
│  │ (mem/disk) │  │  │  │ (mem/disk) │  │  │  │ (mem/disk) │  │
│  └────────────┘  │  │  └────────────┘  │  │  └────────────┘  │
└──────────────────┘  └──────────────────┘  └──────────────────┘
        ▲                       ▲                       ▲
        └─────────── 集群管理器：Standalone / YARN / Kubernetes ────┘
```

Driver 内三件套：`SparkContext`（入口）+ `DAGScheduler`（按 shuffle 把 DAG 切成 Stage）+ `TaskScheduler`（把 Task 派给 Executor）。每个应用独占自己的 Executor 进程，进程内多线程跑 Task，BlockManager 管理 cache 与 shuffle block `[apache-spark__cluster-overview]`。Executor 全程常驻——应用结束才销毁，因此应用间数据无法直接共享，必须落到外部存储。

**执行模型**：Spark 的核心抽象是 **RDD（resilient distributed dataset）**——一个不可变、分布式、可重建的多集合，通过 lineage（血缘）实现容错 `[wikipedia__apache-spark]`。DataFrame / Dataset API 在 RDD 之上提供结构化视图；Spark SQL 把 SQL / DataFrame 翻成物理执行计划，最终都落到 RDD transformation。运行时把作业建模为 **DAG**：节点是 RDD，边是 transformation，宽依赖（shuffle）切分 Stage，每个 Stage 内的 task 数 = partition 数。

DAG → Stage → Task 的层次是 Spark 调度的根：

| 层次 | 含义 | 触发 |
|---|---|---|
| Job | 一个 action（save / collect）触发一个 Job | RDD action |
| Stage | Job 内按 shuffle 边界切成多个 Stage | DAGScheduler |
| Task | Stage 内按 partition 切成多个 Task，每个 Task 处理一个 partition | TaskScheduler |

容错靠 **lineage**：某个 Executor 失败、某段 RDD 丢失，Driver 重放该 RDD 的 transformation 链重建丢失的 partition，无需重启整个作业 `[wikipedia__apache-spark]`。这是 RDD"resilient"的语义。

**优化器**：Spark SQL 用 **Catalyst**——一个基于规则（RBO）+ 代价（CBO）的查询优化器，能把 SQL / DataFrame 翻成物理执行计划 `[wikipedia__apache-spark]`。Catalyst 的处理链：

```
SQL / DataFrame
   │  Unresolved Relation
   ▼
Analyzer  ──►  Resolved Plan       （catalog 绑定 schema）
   │
Optimizer  ──►  Optimized Plan     （谓词下推 / 列裁 / 常量折叠 / 谓词推断）
   │
Physical Planner ──►  Physical Plan  （选 join 策略 / shuffle / broadcast）
   │
Codegen  ──►  WholeStageCodegen      （把算子融合成一段 Java 字节码）
   │
RDD DAG
```

Catalyst 的两条关键能力与湖表格式直接相关：

- **谓词下推**：把 `WHERE ts >= '2026-06-01'` 推到 Iceberg source，让 source 决定跳过哪些 manifest / data file；
- **列裁**：只读 SELECT 中出现的列，对 Parquet/ORC 列存直接生效。

Spark 3.x 引入 **AQE（Adaptive Query Execution）**——运行时根据已完成的 Stage 统计动态调整后续 Stage（如把 sort-merge join 改成 broadcast join、合并小 partition、split skewed partition）。这是 Catalyst 静态优化之外的自适应补丁。

**湖表集成面**：Spark 通过 `DataSourceV2` 走 `IcebergSource`，能直接读 Iceberg metadata 中的 manifest 做分区裁剪 + 文件级裁剪，避免全表扫描。下推链路：

```
┌──────────────────────────────────────────────────────────────┐
│                  Spark Driver (Catalyst)                      │
│   SQL  →  Unresolved Plan  →  Optimized Plan  →  RDD DAG     │
└────────────┬─────────────────────────────────────────────────┘
             │  pushdown: partition filter / predicate / columns
             ▼
┌──────────────────────────────────────────────────────────────┐
│        Iceberg REST Catalog  /  Hive Metastore                │
│   metadata.json → manifest-list → manifest → data file       │
└────────────┬─────────────────────────────────────────────────┘
             │  scan task file-path list
             ▼
┌──────────────────────────────────────────────────────────────┐
│         Spark Executors  (Parquet/ORC readers)                │
│   columnar read → vectorized proc → shuffle → write          │
└──────────────────────────────────────────────────────────────┘
```

Catalyst 把谓词下推到 `IcebergSource`，source 读 manifest 的 partition summary + data file 统计做裁剪，最终只把需要的 file-path 列表发给 Executor。Spark 在湖上还有两条附加能力是 Flink 没有的：**hidden partitioning**（按 `days(ts)` 分区但 SQL 写 `WHERE ts >= ...`，Catalyst 自动翻译）和 **computed column**（建表时声明派生列）。Structured Streaming 以 micro-batch 模型工作——trigger 间隔到了，把新到的数据作为一个 batch 跑一遍 DataFrame，结果原子写入 Iceberg。Spark 4.x 的 Real-Time Mode (RTM) 试图把端到端延迟压到亚秒，但仍然不是 event-at-a-time `[wikipedia__apache-spark]`。

#### 1.2 Trino / Presto · 联邦查询与 MPP

**定位**：联邦交互式 BI。Trino（前身 Presto）的设计目标是"query large data sets distributed over one or more heterogeneous data sources"——典型的 MPP / exchange-based 架构，coordinator 负责解析、优化、调度，worker 负责执行，中间结果通过 exchange 在 worker 间流转 `[trino__overview]`。Meta 在 ICDE 2019 / SIGMOD 2023 论文里把"SQL on everything"作为 Presto 的核心定位 `[facebook__presto-sql-on-everything-icde-2019]` `[meta__presto-decade-sql-analytics-sigmod-2023]`。

**进程模型**：

```
┌──────────────────────────────────────────────────────────────┐
│                  Coordinator                                   │
│   SQL  →  Parser  →  Logical Plan  →  Optimizer  →  Physical │
│   Stage/Fragment 切分 ─► 调度到 Worker                          │
└────────────┬─────────────────────────────────────────────────┘
             │  Fragment 调度 + exchange 数据流
             ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│  Worker 1 (JVM)  │  │  Worker 2 (JVM)  │  │  Worker N (JVM)  │
│  Task × N        │  │  Task × N        │  │  Task × N        │
│  向量化执行       │  │  向量化执行       │  │  向量化执行       │
└──────────────────┘  └──────────────────┘  └──────────────────┘
        ▲                       ▲                       ▲
        └────────── exchange（shuffle / broadcast）──────────┘
```

Coordinator 把查询切成多个 **Fragment**（stage 的等价物），每个 Fragment 在多个 Worker 上跑多个 Task；Fragment 之间通过 **exchange** 传递数据——这是 Trino MPP 的本质特征，区别于 Spark 的"shuffle 落盘 + 下游 stage 拉"模型。Presto 与 Trino 的分叉（2020 年）后，社区有 PrestoDB（Meta 主导）与 Trino（原班人马）两条线。湖上集成文档 Trino 更完整。

**执行模型**：MPP + 向量化。每条 Task 内部按 **morsel-driven** 调度——把输入切成小块（morsel），算子在 morsel 间 pipeline 执行，避免一次拉一大块到内存。这与 Spark 的"一个 Task 跑完一个 partition"形成对照——Trino 的并发度由 morsel 数决定，不受 partition 数约束。

**优化器**：Trino 用基于代价的优化器（CBO），统计信息来自 connector（如 Iceberg 的 manifest / file 统计）。Optimizer 决定 join 顺序、join 策略（broadcast vs distributed）、聚合是否分布化。Trino 不做 Catalyst 那种 RBO/CBO 分层，所有规则都在 cost 模型下统一排序。

**湖表集成面**：通过 **Connector SPI**——每个数据源（Iceberg / Delta / Hudi / Hive / object storage / MySQL / Kafka）实现一个 connector `[trino__overview]`。这是 Trino 联邦能力的根——同一个 SQL 可以 join 跨源。Iceberg connector 直接读 metadata.json + manifest，做分区裁剪 + 谓词下推 + 列裁。**限制**：Trino 设计哲学是"读为主"，写入能力有限；湖上的回填、合并还是 Spark 的事。交互式延迟优先于吞吐——不适合跑 100 TB 的 ETL，但适合亚秒到几十秒级的 BI 查询。

#### 1.3 DuckDB · 嵌入式向量化

**定位**："OLAP 的 SQLite"——嵌入式、单进程、零部署。DuckDB 由荷兰 CWI 研究组开发，特性被官方文档概括为 Simple / Portable / Feature-Rich / Fast / Extensible / Free / Thoroughly Tested 七条 `[duckdb__why-duckdb]`。

**进程模型**：无 server 进程，编译产物是单一 header + 单一 cpp 文件（amalgamation），直接嵌入宿主进程；可直接读 Pandas DataFrame 而无需拷贝 `[duckdb__why-duckdb]`。DuckDB 在湖上的位置很清晰：**单节点加速、本地探索、CI 查询、数据科学家 notebook 内查询**。它不与 Spark / Trino 竞争分布式场景，而是替代"先用 Spark 跑一段 Python 才能看 schema"的工作流。

```
┌────────────────────────────────────────────────────┐
│  宿主进程（Python / R / CLI / notebook）             │
│  ┌──────────────────────────────────────────────┐  │
│  │  DuckDB embedded engine                       │  │
│  │  Parser → Optimizer → Vectorized Executor    │  │
│  │  Storage / Parquet Reader / Iceberg ext       │  │
│  └──────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────┘
```

**执行模型**：**columnar-vectorized**——查询仍是解释执行，但一次处理一个"vector"（典型 2048 行），大幅摊薄逐行的调度开销。受 MonetDB/X100 启发 `[duckdb__why-duckdb]`。与 PostgreSQL / SQLite 的逐行模型相比，OLAP 查询能快一个数量级。MVCC 由定制化的批量优化并发控制实现，提供 ACID 事务 `[duckdb__why-duckdb]`。

**优化器**：DuckDB 用基于规则的优化器 + 部分代价估算（join 顺序、filter 下推到 Parquet reader）。优势在于向量化执行引擎本身——优化器相对简单，但执行效率高。

**湖表集成面**：Parquet、JSON、ICU、HTTP(S)/S3、Iceberg、Delta 都是 extension 形式 `[duckdb__why-duckdb]`。DuckDB 的 Iceberg extension 和 Delta extension 让它可以直接 `SELECT * FROM read_iceberg(...)` 而无需起一个集群。下推能力：filter 下推到 Parquet row group 级、列裁、statistics 利用。

#### 1.4 DuckLake · "表格式折回 SQL DB"

**定位**：DuckDB 团队 2024 年提出的"反湖表格式"设计——其 manifesto 直白地指出：Iceberg / Delta 早期为了避免依赖数据库而把元数据塞进 blob store，但实际部署最终都加了 catalog service（用数据库做单行版本号管理），却没回头修正文件层级的设计妥协 `[ducklake__manifesto]`。

**架构**：双层分离。数据文件留在开放格式（Parquet）和对象存储上——保证可扩展性、避免锁定；所有元数据搬进一个标准 SQL DB——catalog、snapshot、schema、file 列统计、表列统计都做成几张关系表，所有"表操作"翻译成对这几张表的纯 SQL 事务 `[ducklake__manifesto]` `[ducklake__spec-introduction]`。

```
┌────────────────────────────────────────────────────┐
│  任意 SQL DB（Postgres / SQLite / DuckDB / ...）    │
│  ┌──────────────────────────────────────────────┐  │
│  │  ducklake_data_file                          │  │  ← 元数据表
│  │  ducklake_table_stats                        │  │
│  │  ducklake_table_column_stats                 │  │
│  │  ducklake_file_column_statistics             │  │
│  │  ducklake_snapshot                           │  │
│  │  ducklake_snapshot_changes                   │  │
│  └──────────────────────────────────────────────┘  │
└────────────────────┬───────────────────────────────┘
                     │  file path 引用
                     ▼
┌────────────────────────────────────────────────────┐
│  对象存储（S3 / GCS / Azure / 本地）                 │
│  ┌──────────────────────────────────────────────┐  │
│  │  Parquet 数据文件                             │  │  ← 数据文件
│  └──────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────┘
```

写入一次 `INSERT INTO demo VALUES (42), (43);` 在 catalog DB 内对应一个事务：往 `ducklake_data_file` 插 Parquet 路径、往 `ducklake_table_stats` 更新行数、往 `ducklake_table_column_stats` 更新 min/max、往 `ducklake_file_column_statistics` 写文件级统计、往 `ducklake_snapshot` 创建新 snapshot 行、往 `ducklake_snapshot_changes` 记变更原因 `[ducklake__manifesto]`。

**与 Iceberg/Delta 的对比**：

| 维度 | Iceberg / Delta | DuckLake |
|---|---|---|
| 元数据存储 | blob 上的 manifest 文件 + catalog 单行版本 | SQL DB 内的多张关系表 |
| 元数据访问 | 多次 HTTP round trip | 一次 SQL 查询 |
| 元数据事务 | OCC + 重试 | SQL DB 的事务（Postgres 也能上千 TPS）|
| Snapshot 数量 | 受小文件数量约束 | 元数据只是几行，可支持百万级 |
| 实现复杂度 | 需要独立 catalog 服务 | 任意 ACID SQL DB 都能做 |
| 与生态契合 | 已是事实标准 | 仍是 DuckDB 周边生态 |

DuckLake 的现实意义不在于"替代 Iceberg"，而在于：**给那些已经在用 Postgres / Snowflake / BigQuery 的团队，提供了一个不需要再起 catalog 服务的轻量湖表格式**。它也印证了一个趋势：catalog 数据库化、数据文件 Parquet 化，是行业收敛方向（BigQuery 用 Spanner、Snowflake 用 FoundationDB 做元数据 `[ducklake__manifesto]`）。

### 二、流计算引擎：四层流图

数据湖的"流"侧不是单一引擎，而是四层叠加：消息队列 → 流式存储 → 流处理 → 流批契约。下图给出整体拓扑：

```
┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│  Kafka /     │   │  Fluss       │   │  CDC 源       │
│  Redpanda    │   │ (broker +    │   │ (Debezium /  │
│ (消息队列)    │   │  KV + 状态)  │   │  Flink CDC)  │
└──────┬───────┘   └──────┬───────┘   └──────┬───────┘
       │                   │                  │
       ▼                   ▼                  ▼
┌──────────────────────────────────────────────────────┐
│            Flink（流处理 / 状态后端 / checkpoint）        │
└──────────────────────┬───────────────────────────────┘
                       │  sink
                       ▼
┌──────────────────────────────────────────────────────┐
│      Paimon / Iceberg / Hudi  （湖表格式 sink）         │
└──────────────────────────────────────────────────────┘
```

#### 2.1 Flink · event-at-a-time 与 Chandy-Lamport

**定位**：Apache Flink 是分布式流处理框架，2014 年从 Stratosphere 项目孵化，2014 年 12 月成为 Apache 顶级项目。Flink 的核心定位是"event-at-a-time"的流引擎，与 Spark 的 micro-batch 形成对照——后者天然以批为单位，前者天然以事件为单位 `[wikipedia__apache-flink]`。

**进程模型**：

```
┌──────────────────────────────────────────────────────┐
│              JobManager (Dispatcher + ResourceManager)│
│   JobGraph → ExecutionGraph → 调度 Task 到 TaskManager │
│   CheckpointCoordinator: 周期性发起 barrier             │
└────────────┬─────────────────────────────────────────┘
             │  barrier 流向 + task 调度
             ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│ TaskManager 1    │  │ TaskManager 2    │  │ TaskManager N    │
│  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────────┐  │
│  │ Task Slot  │  │  │  │ Task Slot  │  │  │  │ Task Slot  │  │
│  │ (Operator) │  │  │  │ (Operator) │  │  │  │ (Operator) │  │
│  │ State      │  │  │  │ State      │  │  │  │ State      │  │  ← keyed / operator state
│  │ Backend    │  │  │  │ Backend    │  │  │  │ Backend    │  │  ← heap / RocksDB
│  └────────────┘  │  │  └────────────┘  │  │  └────────────┘  │
└──────────────────┘  └──────────────────┘  └──────────────────┘
        ▲                       ▲                       ▲
        └────── 持久化 checkpoint 写到 HDFS / S3 ─────────┘
```

JobManager 把 JobGraph 转 ExecutionGraph 后调度，每个 Task 在 TaskManager 的 Task Slot 内运行，State Backend 跟着 Task 走。CheckpointCoordinator 周期性向 source 注入 barrier，barrier 随流流向下游，每个算子在 barrier 处对齐后做状态快照。

**执行模型**：**event-at-a-time** dataflow。Flink 程序由"流 + transformation"构成——"a stream is a (potentially never-ending) flow of data records, and a transformation is an operation that takes one or more streams as input and produces one or more output streams" `[wikipedia__apache-flink]`。这与 Spark 的 micro-batch 根本不同：Flink 不"凑批"，每来一条事件就触发算子，端到端延迟可压到毫秒级。

Flink 2.0 起 DataSet API 已废弃，DataStream API 与 Table API / SQL 都能跑 bounded 与 unbounded 数据；批是流的特例 `[wikipedia__apache-flink]`。Table API / SQL 走 **Apache Calcite** 优化器——把关系代数算子翻成 DataStream 程序 `[wikipedia__apache-flink]`。

**优化器与容错**：

- **状态管理**：Flink 的 state backend（heap / RocksDB）+ operator state + keyed state 是流处理区别于批的根本——窗口聚合、join、CDC 都依赖状态。Keyed state 按 key 分片存在 TaskManager，operator state 按 parallel subtask 分片。
- **Checkpoint**：基于 **Chandy-Lamport 分布式快照算法**——异步周期性 snapshot 状态与源 offset，失败时回放，实现 exactly-once `[wikipedia__apache-flink]` `[apache-flink__checkpointing]`。核心机制是 **barrier**：CheckpointCoordinator 向 source 注入一个 barrier 标记，barrier 随事件流流向下游；每个算子在 barrier 到达时：
  1. 暂停处理新事件（或对齐多个上游的 barrier）；
  2. 异步把当前 state 写到持久存储（HDFS / S3）；
  3. 把 barrier 转发到下游。
  
  所有算子的 state snapshot 组成一个全局一致的快照——失败时从最近 checkpoint 恢复 source offset + state，重放这段事件，达到 exactly-once 语义 `[apache-flink__checkpointing]`。Flink 2.0 引入新的 state backend 与 **Disaggregated State Management**（VLDB 论文 `[vldb__disaggregated-state-management-flink-2]`），把 state 从 TaskManager 本地存储解耦到远端，便于扩缩容。
- **Savepoint**：手动触发的 checkpoint，用于版本升级、并行度变更 `[wikipedia__apache-flink]`。与 checkpoint 区别：checkpoint 是自动周期性、面向失败恢复；savepoint 是手动触发、面向作业升级。
- **Watermark**：event-time 处理的核心——一个单调递增的时间戳标记，告诉算子"小于该时间戳的事件不会再来了"，从而触发窗口聚合。这是 Flink 处理乱序事件的根本机制。
- **Flink CDC**：2024 年 Flink Forward 宣布 Flink CDC 进入主线，支持 YAML 声明式 CDC 流，进一步降低入湖门槛 `[wikipedia__apache-flink]`。

**湖表集成面**：Flink 与 Iceberg 的集成（`flink-iceberg` 模块）支持：DataStream / Table API 写入；`INSERT INTO` / `INSERT OVERWRITE`（仅批模式）；从历史 snapshot 增量流读；branch 写入 `[apache-flink__iceberg-connector]`。**限制**：Flink 不支持创建带 hidden partitioning 的 Iceberg 表，也不支持 computed column `[apache-flink__iceberg-connector]`——这两个是 Spark 独有的能力，迁移时要注意。

#### 2.2 Fluss · 流式存储与 Paimon 协同

**定位**：Apache Fluss（Incubating）是 2024 年出现的新项目，定位是"open-source, lakehouse-native streaming storage"——把消息 broker、在线 KV store、流处理 state backend、湖冷存储折叠为单一底层 `[apache-fluss__home]`。

**架构**：

```
┌──────────────────────────────────────────────────────────────┐
│                  Coordinator Server                            │
│   分区分配 / TabletServer 调度 / Tiering 调度                  │
└────────────┬─────────────────────────────────────────────────┘
             │
             ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│  TabletServer 1  │  │  TabletServer 2  │  │  TabletServer N  │
│  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────────┐  │
│  │ Log Tier   │  │  │  │ Log Tier   │  │  │  │ Log Tier   │  │  ← 流式 log（亚秒可见）
│  │  (Hot)     │  │  │  │  (Hot)     │  │  │  │  (Hot)     │  │
│  ├────────────┤  │  │  ├────────────┤  │  │  ├────────────┤  │
│  │ PK Table   │  │  │  │ PK Table   │  │  │  │ PK Table   │  │  ← primary-key 表（lookup）
│  │  (Hot)     │  │  │  │  (Hot)     │  │  │  │  (Hot)     │  │
│  └────────────┘  │  │  └────────────┘  │  │  └────────────┘  │
└────────┬─────────┘  └────────┬─────────┘  └────────┬─────────┘
         │                     │                     │
         └──────────  Tiering Service ───────────────┘
                              │  周期归档
                              ▼
                 ┌──────────────────────────┐
                 │  Paimon / Iceberg / Lance │  ← 冷层（默认 Paimon）
                 │  (Cold Tier, 对象存储)    │
                 └──────────────────────────┘
```

- **热层（Hot Tier）**：Coordinator Server + Tablet Servers，提供日志流（log）和 primary-key 表，亚秒级新鲜度。
- **冷层（Cold Tier）**：通过 Tiering Service 把热层数据持续归档到 Iceberg / Paimon / Lance（Apache Paimon 是默认）。
- **读模式**：流读、批读、lookup join、union read（合并热层与冷层）。

Fluss 与 Paimon 的协同是关键：Fluss 解决"Kafka + Flink state + Paimon"三段式架构中"流到批"的衔接问题，把 broker 和 streaming state backend 合一，让数据从写入到可查的时间从分钟级压到秒级。**取舍**：Fluss 引入新的存储组件，团队需要承担其运维成本；它对已经在用 Kafka + Paimon 的团队价值最大，对纯批场景没有收益。

#### 2.3 Kafka / Redpanda · 消息队列与 CDC 入湖前置

**定位**：CDC 入湖前置缓冲。Kafka 由 LinkedIn 在 2011 年开源，是分布式 event store + stream-processing 平台。其核心设计是"分区有序的 append-only log + consumer group"——保留消息在持久 log 中，多个 consumer 可以按各自 offset 独立读 `[wikipedia__apache-kafka]`。2025 年 Kafka 引入 "Queues for Kafka"，增加 share group，让 consumer 数量可以超过分区数，弥补了传统 consumer group 下"过度分区"的痛点 `[wikipedia__apache-kafka]`。

**架构**：

```
┌──────────────────────────────────────────────────────────────┐
│                  Producer                                      │
│   (Debezium / Flink CDC / 应用)                                 │
└────────────┬─────────────────────────────────────────────────┘
             │  append
             ▼
┌──────────────────────────────────────────────────────────────┐
│              Kafka Cluster (Broker 集群)                       │
│   ┌──────────────────────────────────────────────────┐        │
│   │  Topic A                                          │        │
│   │   ├── Partition 0  [msg, msg, msg, ...]           │ ← 分区有序
│   │   ├── Partition 1  [msg, msg, msg, ...]           │   append-only log
│   │   └── Partition N  [msg, msg, msg, ...]           │        │
│   └──────────────────────────────────────────────────┘        │
└────────────┬─────────────────────────────────────────────────┘
             │  consumer group / share group (2025)
             ▼
┌──────────────────────────────────────────────────────────────┐
│       Consumer (Flink / Spark Streaming / 应用)                │
└──────────────────────────────────────────────────────────────┘
```

Kafka 在湖上的位置：**CDC 入湖前置缓冲**。Debezium / Flink CDC 把 OLTP 数据库的 binlog 推到 Kafka topic，再由 Flink / Spark Streaming 消费并写入湖表。这种模式的好处是解耦：上游 OLTP 不感知湖的存在，下游可以重放。

**Redpanda** 是 Kafka 协议兼容的 C++ 实现，主打 thread-per-core、无 JVM、云原生 tiered storage。其 Iceberg Topics 集成允许直接把 topic 数据以 Iceberg 表格式写入对象存储，跳过 Flink 这一层——`It is not possible to append topic data to an existing Iceberg table that is not created by Redpanda`，也就是说 Redpanda 自己充当 Iceberg 写入器 `[redpanda__about-iceberg-topics]`。这种设计适合"消息流 → 直接 BI 查询"的简单链路，但失去了 Flink 的状态计算能力。

### 三、流批统一的三条实现路径

流批统一是数据湖的核心承诺，但实现路径不止一条。下表对比三条主流路径：

| 路径 | 流侧 | 批侧 | 契约 | 优点 | 局限 |
|---|---|---|---|---|---|
| **A. Paimon changelog → Iceberg snapshot** | Flink + Paimon | Spark / Trino + Iceberg | 通过 XTable / Arrow 转换 | Paimon 流友好、Iceberg BI 友好，各取所长 | 需要表格式转换工具，延迟分钟级 |
| **B. Flink + Iceberg v3 deletion vector** | Flink 直接写 Iceberg | Spark / Trino 读同一份 Iceberg | deletion vector 表达 row-level update | 真正的"一份数据"，无需复制 | Flink 写 Iceberg 的 row-level update 仍是新特性，生产案例少 |
| **C. Spark Structured Streaming + Iceberg** | Spark 微批写 Iceberg | Spark 批读同一份 Iceberg | snapshot + micro-batch | 单引擎栈简单，与 Spark SQL/ML 一致 | micro-batch 延迟秒级到分钟级，不适合亚秒流 |

#### 3.1 路径 A：Paimon changelog → Iceberg snapshot

Paimon 设计上就是流表合一——manifest 文件同时记录 LSM data file 和 changelog file，从 snapshot 出发可以读到当前状态，从 changelog 出发可以读到增量变更 `[apache-paimon__basic-concepts]`。Flink 把 CDC / 聚合结果写入 Paimon 后，下游可以：
- **批读 Paimon**：直接 SQL 查询当前 snapshot。
- **流读 Paimon**：Flink 消费 changelog，做下游聚合或写走。

如果批侧生态（Doris / StarRocks / Trino）对 Iceberg 支持更好，可以用 Apache XTable（原 OneTable）做表格式互转——把 Paimon 的 snapshot 元数据投影成 Iceberg 的 metadata.json + manifest。代价是转换有延迟（分钟级），且不是所有 Paimon 特性都能无损映射到 Iceberg。

#### 3.2 路径 B：Flink + Iceberg v3 deletion vector

Iceberg v3 引入 deletion vector（位置删除向量，存于 Puffin 文件），让 row-level update 不再依赖 copy-on-write 全文件重写，也不依赖 equality delete 的查询时过滤。Flink + Iceberg v3 的路径是：Flink 把 CDC 事件流式写入 Iceberg，update/delete 通过 deletion vector 表达，批侧引擎（Spark / Trino / DuckDB）读 Iceberg 时按 vector 跳过被删行。

这条路径的诱人之处是"真正一份数据"——没有 Paimon 与 Iceberg 的转换延迟。但工程现实是：Flink 写 Iceberg 的 row-level update 路径在 Flink 社区仍是较新特性（截至 2026 年），生产案例不多，且 deletion vector 的 compaction / 清理需要额外调度。**适用场景**：批侧 BI 是主要负载、流侧延迟可接受秒级、且团队有 Iceberg 运维能力。

#### 3.3 路径 C：Spark Structured Streaming + Iceberg

这是"单引擎栈"路径——Spark 既是流也是批。Structured Streaming 以 micro-batch 模型工作：trigger 间隔到了，把新到的数据作为一个 batch 跑一遍 DataFrame，结果原子写入 Iceberg。Spark 4.x 的 Real-Time Mode 试图把延迟压到亚秒，但本质仍是 micro-batch `[wikipedia__apache-spark]`。

这条路径适合：
- 团队已经是 Spark 重度用户，不想引入 Flink。
- 流侧延迟可接受秒级（不是真正的实时风控）。
- 流和批的业务逻辑高度一致（同一段 DataFrame 代码两种跑法）。

**不适合**：要求 event-time + watermark + complex state 的流处理（如 CEP 模式匹配、超大 keyed state）——这些 Flink 的优势区 Spark 难以替代。

### 四、Spark vs Trino vs DuckDB 选型矩阵

下面这张矩阵给出选型决策的"骨架"。读者可以根据自己业务在三个维度（数据规模、延迟要求、运维预算）上的位置，判断该选哪个引擎或哪几个引擎组合。

```
                  数据规模 ──────────────────►
                  KB    MB    GB    TB    PB
           ┌─────┬─────┬─────┬─────┬─────┐
   亚秒    │DuckDB│DuckDB│Trino│Trino│  -  │
   秒级    │DuckDB│DuckDB│Trino│Trino│Spark│
   分钟级  │DuckDB│DuckDB│Trino│Spark│Spark│
   小时级  │  -  │  -  │Spark│Spark│Spark│
           └─────┴─────┴─────┴─────┴─────┘
   延迟要求 ▲
```

补充说明：

- **DuckDB** 在 KB-GB 量级是首选——嵌入式、零运维、向量化执行比 Trino 起集群便宜得多。
- **Trino** 在 GB-TB 量级、亚秒到分钟级延迟、跨源联邦场景是首选——MPP + connector 模型无替代。
- **Spark** 在 TB-PB 量级、分钟到小时级延迟、需要复杂 ETL / ML pipeline 是首选——Catalyst + DataFrame + MLlib 一体。
- **多引擎共存**是常态——典型湖仓会用 Spark 跑 ETL 入 Iceberg，Trino 提供 BI 查询，DuckDB 让数据科学家本地探索同一份 Iceberg。表格式是契约，引擎是可替换的实现。

## 陷阱与边界

1. **"流批统一"不等于"流批性能相同"**。Flink 流读 Paimon changelog 的吞吐和延迟，与 Spark 批读 Paimon snapshot 的吞吐，是两套不同的性能模型。架构师不要在选型阶段把"统一"误读为"性能对等"。

2. **Spark Structured Streaming 的 micro-batch 延迟不是"实时"**。即使 4.x 引入 Real-Time Mode，trigger interval 仍是延迟下界。把 Spark Streaming 用在要求亚秒级响应的实时风控场景，是常见的错位。

3. **Flink 写 Iceberg 的限制容易在迁移中才暴露**。Hidden partitioning 和 computed column 在 Flink 创建 Iceberg 表时不支持 `[apache-flink__iceberg-connector]`——如果业务依赖这两个特性，建表必须用 Spark，Flink 只能写入已存在的表。

4. **DuckDB 不是分布式引擎，不要硬撑**。把 DuckDB 当 Trino 用、试图让它扫 PB 级数据是徒劳。它的价值是单机加速和本地探索，分布式场景仍要交给 Spark / Trino。

5. **DuckLake 不解决"是否需要 catalog 服务"的问题，它把 catalog 服务变成了"任意 SQL DB"**。这降低了运维门槛，但也意味着 catalog DB 的可用性、备份、合规全部要团队自己承担——用 Postgres 做 DuckLake catalog 时，Postgres 的 RPO/RTO 就是湖表的 RPO/RTO。

6. **Fluss 不是 Kafka 替代**。Fluss 把 broker 和 streaming state backend 折叠，但其生态、连接器、运维工具远不如 Kafka 成熟。在 Kafka 已经稳定运行的团队，引入 Fluss 的边际收益要仔细计算。

7. **Redpanda Iceberg Topics 是简化链路，不是状态计算**。它适合"消息流 → 直接 BI 查询"的简单场景，但一旦需要流式聚合、join、CEP，仍要回到 Flink + Kafka 模式。

8. **表格式与引擎的"协议 vs 实现"边界要分清**。Iceberg spec 规定了 deletion vector 的语义，但具体引擎是否实现、是否走 vectorized reader、是否下推，是各自的选择。同一份 Iceberg 表在不同引擎下的扫描计划可能差一个数量级——架构师在选型时要看 engine 的 release notes，不要假设"支持 Iceberg = 性能对等"。

9. **Spark 的"RDD lineage"与 Flink 的"checkpoint"是两套不同的容错模型**。Spark 靠 lineage 重放丢失的 partition——适合批（数据已落盘）；Flink 靠 checkpoint 周期性快照 state——适合流（state 在内存 / RocksDB）。把 Spark 的容错思维套到 Flink 上会忽略 state 的运维成本；反过来会把 batch 的"失败重跑"误读为"必须做 checkpoint"。

10. **Trino 的"connector 联邦"对湖表格式有微妙影响**。同一个 SQL 跨 Iceberg + MySQL join 时，Trino 不会下推 join 到 MySQL，而是把 MySQL 数据拉到 worker 做内存 join——大表 join 时容易 OOM。架构师设计联邦查询时要看 EXPLAIN 确认下推边界。

## 参考文献

本地来源：

- `wikis/wikipedia__apache-spark.html` — Apache Spark 概览、Catalyst、Structured Streaming、SDP `[wikipedia__apache-spark]`
- `wikis/wikipedia__apache-flink.html` — Apache Flink 流批统一、checkpoint、savepoint `[wikipedia__apache-flink]`
- `wikis/wikipedia__apache-kafka.html` — Apache Kafka 分区 log、Queues for Kafka `[wikipedia__apache-kafka]`
- `docs/spark/apache-spark__cluster-overview.html` `[apache-spark__cluster-overview]` — Spark Driver/Executor/Stage/Task 模型
- `docs/spark/apache-spark__structured-streaming.html`、`docs/spark/apache-spark__sql-ref.html` — Spark SQL 与流文档
- `docs/trino/trino__overview.html` `[trino__overview]`、`docs/trino/trino__iceberg-connector.html` — Trino 联邦查询与 Iceberg connector
- `docs/flink/apache-flink__iceberg-connector.html` `[apache-flink__iceberg-connector]` — Flink + Iceberg 集成
- `docs/flink/apache-flink__checkpointing.html` `[apache-flink__checkpointing]`、`docs/flink/apache-flink__concepts.html` — Flink 状态与 checkpoint
- `docs/fluss/apache-fluss__home.html` `[apache-fluss__home]` — Apache Fluss 定位
- `docs/duckdb/duckdb__why-duckdb.html` `[duckdb__why-duckdb]` — DuckDB 设计哲学
- `docs/ducklake/ducklake__manifesto.html` `[ducklake__manifesto]`、`specs/ducklake/ducklake__spec-introduction.html` `[ducklake__spec-introduction]` — DuckLake manifesto 与 spec
- `docs/redpanda/redpanda__about-iceberg-topics.html` `[redpanda__about-iceberg-topics]` — Redpanda Iceberg Topics
- `docs/kafka/confluent__kafka-connect-overview.html` — Kafka Connect 入湖
- `docs/paimon/apache-paimon__basic-concepts.html` `[apache-paimon__basic-concepts]` — Paimon snapshot / changelog
- `papers/query-engines/usenix-nsdi__spark-rdd-zaharia-2012.pdf` — Spark RDD / lineage 论文
- `papers/query-engines/databricks__spark-sql-sigmod-2015.pdf` — Spark SQL / Catalyst 论文
- `papers/query-engines/facebook__presto-sql-on-everything-icde-2019.pdf` `[facebook__presto-sql-on-everything-icde-2019]`、`papers/query-engines/meta__presto-decade-sql-analytics-sigmod-2023.pdf` `[meta__presto-decade-sql-analytics-sigmod-2023]` — Presto / Trino 论文
- `papers/streaming/deb__apache-flink-stream-batch-single-engine.pdf` — Flink 流批统一论文
- `papers/streaming/vldb__disaggregated-state-management-flink-2.pdf` `[vldb__disaggregated-state-management-flink-2]` — Flink 2.0 解耦状态后端
- `papers/streaming/vldb__ursa-lakehouse-native-streaming-kafka.pdf` — Urska 论文（湖原生流存储参考）
- `papers/query-engines/apache__datafusion-sigmod-2024.pdf` — DataFusion 嵌入式查询引擎
- `papers/query-engines/duckdb__sigmod-2019-demo.pdf` — DuckDB SIGMOD demo

<div style="page-break-after: always;"></div>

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

<div style="page-break-after: always;"></div>

# Module 15 · ML 训练在湖上

## 开篇 Why

ML 训练对存储的 I/O 模式与 BI 分析截然不同：训练 epoch 内需要按 row_id 反复随机抽取样本（shuffle 后再喂给 GPU），同一份语料被多 epoch 重读、多次特征回填（backfill embedding）、版本回滚（用上周语料回归测试新模型）。这些诉求落在 Parquet/Iceberg 上很吃力——Parquet 的 row group 设计为顺序扫描优化，随机读单行也要把整个 row group 拉到内存，I/O 放大严重；Iceberg 的 schema evolution 本身是 metadata-only 操作 `[iceberg-spec-source.md §Evolution]`（add column 不重写 data file），但新列的 backfill 数据写入新 data file 后，旧 row group 不会按新列重组，要等 rewrite data files 操作才能物化；且 Iceberg 没有 fragment-级别的"单列文件追加"机制，多列共存于同一 data file，新增列无法像 Lance 那样独立成文件附加到 fragment。

Lance 把"碎片化随机访问 + 列级零拷贝扩展 + 训练语料 versioning"作为一等设计目标：Fragment + 多数据文件结构让 backfill 只追加新 column 文件、不重写老 column；`stable_row_id` + `next_row_id` 让 row_id 在多版本间稳定可复现；Manifest 的版本号 + tag 让训练脚本可挂载"上周语料"快照。本模块拆解 Lance 训练栈的四个核心机制：Fragment 二维存储、stable_row_id 与 row_id lineage、Data Evolution 零拷贝列扩展、多模训练样本组织。

## 主体 How

### 1. Fragment 二维存储：行切 + 列切同时存在

Lance Table 的核心抽象是 **Fragment**：一个 dataset 被横向切成多个 fragment，每个 fragment 内部纵向再由多个 data file 组成，每个 data file 只承载部分 column。这是典型的"二维存储"——既有行切（fragment）又有列切（data file）。

```
Dataset (Manifest v8)
├── Fragment 0  (id=0, physical_rows=10000)
│   ├── data file A: columns [image_uri, label]      ← 原始列
│   ├── data file B: columns [clip_emb]              ← 后续 backfill
│   └── deletion file: bitmap, deleted=[102, 8765]   ← tombstone
├── Fragment 1  (id=1, physical_rows=10000)
│   ├── data file C: columns [image_uri, label]
│   ├── data file D: columns [clip_emb]
│   └── (无 deletion file)
└── Index section: IVF_PQ on clip_emb
```

[`lancedb__format-table.html` §Fragments]：每个 fragment 有唯一 `uint32` id，按 `max_fragment_id` 递增分配；包含一个或多个 data file（每个 file 存若干 column）以及可选 deletion file。`physical_rows` 字段记原始行数（含被 tombstone 的），当前行数 = `physical_rows - deletion_file.num_deleted_rows`。

为什么对 ML 重要？因为训练时同一行往往需要"原图 + 文本 + 多个 embedding + 元数据"一起读。Fragment 内多文件设计让"先有 image+label 列、之后追加 clip_emb 列、再追加 siglip_emb 列"变成纯追加操作——新 column 落在新 data file 中，老 column 文件零修改。这是 Data Evolution 的物理基础（详见 §3）。

### 2. 训练吞吐与 I/O 模式：随机读 vs 顺序扫描

训练 dataloader 的典型模式是：epoch 开始时 shuffle 全体 row_id，然后按 shuffled 顺序随机抽取样本。这种访问模式对存储是"高并发随机读"。Parquet 在这里崩得很惨——其 row group 设计是为 OLAP 顺序扫描优化的，随机读单行也要把整个 row group（可能 128MB）拉到内存。

[`lance__readme.md`]：Lance 文件格式刻意避开 Parquet-style row group，使用"large random-access-friendly pages"——把页做大、把 page index 与 column metadata 做得可定位，单行读取只需读对应的 page，不放大到 row group。官方 benchmark：在 Oxford Pet 数据集上，Lance 的 batched random access 比 Parquet 和原始图片文件都快 100x `[lance__readme.md §Performance]`：

> "For batched random access, Lance is 100x better than both parquet and raw files."

```
                    Parquet (row group)              Lance (random-access page)
单行随机读 I/O     整 row group（128MB 级）          单 page（spec 推荐 8MB 级）
                   I/O 放大显著                      I/O 放大可控
                   spec 不给固定倍数                 spec 不给固定倍数
epoch 全量扫描     为顺序扫描优化                    random-access-friendly 设计略损
                   spec 不给具体利用率数字          spec 不给具体利用率数字
```

注：表中"~128MB""~8MB"是 Parquet row group / Lance page 的 spec 推荐区间，"I/O 放大显著/可控"是定性描述；spec 与 readme 均未给出具体放大倍数或利用率数字，不应编造。

[`lancedb__format-overview.html` §File Format] 明确说：file format "avoids Parquet-style row groups, uses structural encodings that support efficient random access"。这是 Lance 与 Iceberg/Parquet 在 ML 训练场景的根本差异——Iceberg 的 random access 通过 row group + offset + deletion vector 实现，适合点查但不是 dataloader 全量 shuffle 模式。

### 3. 零拷贝列扩展：Data Evolution 机制

ML 工作流的高频痛点：训练中途发现需要新特征（新 embedding 模型、新 augment 后的图像、新 tag）。在 Iceberg/Parquet 上，新增一列必须重写整个 data file——10 亿行 × 几 KB = TB 级写入。Lance 的 Data Evolution 把这个操作变成"碎片级追加"。

[`lancedb__format-table.html` §Data Evolution]：

> This fragment design enables a new concept called data evolution, which means efficient schema evolution (add column, update column, drop column) with backfill. For example, when adding a new column, new column data are added by appending new data files to each fragment, with values computed for all existing rows in the fragment. There is no need to rewrite the entire table to just add data for a single column. This enables efficient feature engineering and embedding updates for ML/AI workloads.

操作流程（概念示意，具体 API 签名以官方 Python SDK 文档为准）：

```sql
-- Lance SQL DDL：声明新列 + backfill 来源（lancedb__format-table §ALTER TABLE / ADD COLUMNS FROM）
ALTER TABLE train_v1
ADD COLUMNS FROM (
    SELECT image_uri, clip_embedding(image_uri) AS clip_emb
    FROM train_v1
);
```

```python
# 概念示意：Python 路径等价于上面的 SQL
# 1. 已有 dataset，含 image_uri + label
ds = lance.dataset("s3://bucket/train_v1.lance")  # v1, 1B rows

# 2. 训练中途决定加 CLIP embedding
#    Lance 通过 ALTER TABLE ADD COLUMNS FROM 或 Python SDK 的 add_columns 接口
#    底层机制：对每个 fragment 跑 batched inference，生成一个仅含新列的新 data file
#    附加到该 fragment；老 image_uri/label 文件零修改
ds.add_columns(
    {"clip_emb": lambda batch: clip_model.encode(batch["image_uri"])},
    # 新列用新 field id；老 data file 在新版本 manifest 中不再列出此 field id
)

# 3. 提交新版本（Manifest v2，引用 v1 的所有老 data file + 新增的 embedding data file）
#    零重写老列；老 v1 仍可读
```

注：上述 `ds.add_columns(...)` 签名为概念示意，实际 Python API 以官方 SDK 文档为准。Lance 的 DDL 路径 `ALTER TABLE ... ADD COLUMNS FROM` 是 spec 中明确列出的语法（`lancedb__format-table.html §ALTER TABLE`）。

[`lancedb__format-table.html` §Data Files]：每个 data file 存一组 column（field id 列表），新 column 用新 field id 追加新 data file。Field id `-2` 是 tombstone 值——若要"改写"某列（替换为更新版本），把老 data file 在 manifest 中该 field id 标记为 -2，新 data file 用同一 field id 接管；老版本仍能读到老 data file，新版本读到新 data file。

这是 ML 团队最爱的特性：embedding 模型升级（CLIP → SigLIP）不需要重训所有样本存储，只追加 SigLIP 列；老 CLIP 列保留以备回归测试。Embedding 更新成本从 O(全表) 降到 O(单列)。

### 4. 训练数据 versioning 与 time-travel

[`lancedb__format-table.html` §Manifest]：每个 Manifest 携带 `uint64 version`（单调递增）、`Timestamp timestamp`、`string tag`。Manifest 引用所有 fragment 的物理文件，老版本与新版本通过共享 fragment 文件实现 zero-copy 快照（与 Iceberg snapshot 同理）。

特别的是 Lance 的 **stable_row_id** 机制：Manifest 有 `reader_feature_flags` bitmap，bit 2 = "row ids are stable and stored as part of the fragment metadata"；开启后 `next_row_id` 字段生效——每个新行获得稳定的全局 row_id，跨版本不变（即使被删也保留 id）。每个 fragment 通过 `inline_row_ids` 或 `external_row_ids` 存 row_id 序列。

这对 ML 的意义：

- **回归测试**：用上周 v8 版本训练的模型，可在本周 v15 版本上复现同一组样本的 row_id，做样本级 diff
- **特征回填对齐**：CLIP embedding 列追加到 v8，SigLIP embedding 列追加到 v15，两列通过 row_id 对齐到同一原始样本
- **deletion 不破坏 id**：删一行不重排 id，老训练脚本的 row_id 引用仍有效（只是该 id 现在指向 tombstone）

```mermaid
graph LR
    V8[Manifest v8<br/>tag=train-2026-06-20] --> F0_8[Fragment 0 file A]
    V8 --> F1_8[Fragment 1 file C]
    V15[Manifest v15<br/>tag=train-2026-06-27] --> F0_8
    V15 --> F1_8
    V15 --> F0_emb[Fragment 0 file B<br/>clip_emb 新增]
    V15 --> F1_emb[Fragment 1 file D<br/>clip_emb 新增]
    V15 --> DEL[Deletion file<br/>F0 删 row 102/8765]
    style F0_8 fill:#e8f5e9
    style F1_8 fill:#e8f5e9
    style F0_emb fill:#fff3e0
    style F1_emb fill:#fff3e0
```

v8 与 v15 共享 file A、C（绿色），新增 file B、D（橙色）承载 clip_emb 列；v15 多出一个 deletion file 标记 v8 之后删除的两行。训练脚本 `lance.dataset(uri, version=8)` 即可挂载老语料快照做回归测试。

### 5. 多模训练样本组织：图 + 文 + embedding 同表

[`lance__readme.md`]："Native multimodal data support: Store images, videos, audio, text, and embeddings in a single unified format with efficient blob encoding and lazy loading." 多模训练的核心诉求是 sample-level 一致性：一条训练样本 = 1 张图 + 1 段 caption + N 个 embedding + 若干元数据 tag，这些必须在同一行可定位、可联合读取。

Lance 的 schema 设计天然支持：

```python
schema = pa.schema([
    ("image_id", pa.int64()),
    ("image", pa.binary()),                          # 原图 bytes (blob encoding)
    ("caption", pa.string()),
    ("clip_emb", pa.list_(pa.float32(), 768)),       # fixed-size list
    ("siglip_emb", pa.list_(pa.float32(), 1152)),
    ("tags", pa.list_(pa.string())),                 # variable-size list
    ("created_at", pa.timestamp("ms")),
])
lance.write_dataset(train_table, "s3://bucket/multim.lance", schema=schema,
                    mode="create")
```

关键点：

- `image` 列用 blob encoding + lazy loading（不读图就不解码 bytes）
- `clip_emb` 用 fixed-size list（FSL），编码成单列连续内存，dataloader 直接 memcpy 喂 GPU
- Fragment 内多个 data file：图存一个 file（大 bytes）、emb 存另一个 file（数值列）、元数据存第三个 file（小列）
- 训练时按 row_id shuffle，dataloader 一次拉一个 fragment 的 N 行，按列并行读取，零额外 round-trip

对比 Iceberg on Parquet：列存当然也可以，但 Iceberg 的 data file 是"所有列打包"——add column 在 metadata 层零成本，但新列的 backfill 数据要写入新 data file；旧 data file 不带新列、读取时该列返回 null，必须等 rewrite data files 操作才能让新列物化到统一 data file。Lance 的 fragment × data file 二维设计把"加列 + backfill"变成纯追加：新列成独立 data file 附加到 fragment，无需后续 rewrite 阶段。而且 Parquet 的 random access 性能不足以支撑 dataloader 全量 shuffle。

### 6. 训练吞吐对比

| 维度 | Parquet/Iceberg | Lance | 差距来源 |
|------|-----------------|-------|---------|
| 单行随机读 | 整 row group（128MB 级） | 单 page（spec 推荐 8MB 级） | I/O 放大显著；Oxford Pet 100x（readme §Performance） |
| 新增 embedding 列 | metadata 加列零成本，但 backfill 数据需写新 data file + 等 rewrite 物化 | 纯追加 data file 到 fragment，零老列重写 | Lance 无需 rewrite 阶段 |
| 多模同表 lazy load | 不原生 | blob encoding | 内存占用 |
| Versioning cost | snapshot 复制 metadata | 同 | 相当 |
| Row_id 跨版本稳定 | 无 | stable_row_ids | ML 回归友好 |
| 数据扫描吞吐 | 为顺序扫描优化 | random-access-friendly 设计略损 | spec 不给具体利用率数字 |
| Index 与表协同 | 外挂（Puffin 等） | first-class | 事务一致 |

注：表内"~128MB""8MB"是 Parquet row group / Lance page 的 spec 推荐区间；"100x"仅 Oxford Pet benchmark 一处有出处，其他工作负载未给具体倍数。

## 陷阱与边界

1. **stable_row_id 必须显式开启**：Manifest 的 `reader_feature_flags` bit 2 默认不开。若训练脚本依赖 row_id 跨版本稳定，必须确保建表时开启该 flag，否则老 row_id 引用会失效。
2. **Deletion file 不重建索引**：[`lancedb__format-table.html` §Deletion Files]：删除是 tombstone，不重写数据；但 "Deletions can be materialized by rewriting data files with deleted rows removed. However, this invalidates row addresses and requires rebuilding indices, which can be expensive."——一旦做物化（compaction），所有向量索引必须重建。
3. **Lance 文件格式 v1 vs v2 字段映射差异**：v1 的 field id 按位置算，v2 因为可变编码无法从 field id 推出 column index，必须用 `column_indices` 数组。老 reader 遇到 v2 文件会拒绝读，跨团队升级时要注意。
4. **Data Evolution 不等于 schema evolution**：前者是"加列 + backfill 数据"，schema 上的字段类型变更（int32 改 int64）仍需重写。Drop column 在 metadata 层做，但物理空间不立即释放——需 compaction。
5. **Fragment 数量影响随机读并行度**：fragment 太少导致 dataloader 并行不足，太多导致 manifest 膨胀。spec 不给具体行数推荐；工程实践通常按"total fragment 数与 GPU 数 × dataloader worker 数对齐"切分，单 fragment 行数由训练 batch size 与每 epoch 采样次数决定。

## 参考文献

- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-table.html` §Manifest §Fragments §Data Evolution §Deletion Files §Data Files [lance-format-table]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-overview.html` §File Format §Table Format [lance-format-overview]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/lance/lance__readme.md` [lance-readme]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/lakehouse/activeloop__deep-lake-lakehouse-deep-learning-cidr-2023.pdf` [deep-lake-cidr-2023]

<div style="page-break-after: always;"></div>

# Module 16 · 向量检索与多模 RAG

## 开篇 Why

RAG（Retrieval-Augmented Generation）已成为企业 LLM 应用的标配架构，但"embedding + ANN + LLM"的极简理解在多模场景与生产规模下完全不够。资深架构师要面对的真实问题是：CLIP/SigLIP/ColPali/ColQwen 该用哪个？BM25 与 Dense 怎么融合？是否需要 Cross-Encoder 精排？多模 chunking 决策怎么权衡？这些问题的答案不在任何单一论文里，而是一组检索模式与融合策略的组合。

本模块梳理从单塔 CLIP 到多向量 late-interaction 的演进、Hybrid Search 的 RRF/Weighted/LTR 融合、Cross-Encoder 精排的延迟预算分配、检索粒度三角，以及多模 RAG 的 6 种架构模式与 5 类融合策略——为 Module 17 的 RAG on Lake 业务流奠定理论坐标。

## 主体 How

### 1. Embedding 模型谱系：从双塔到 late-interaction

多模检索的 embedding 演进可以拆成三个代际：

#### 第一代：CLIP 双塔对比学习

[`lakehouse-wiki__multimodal-embedding.md`]：CLIP（OpenAI 2021）开创双塔架构——文本塔 `f_t` 与图像塔 `f_v` 各自独立编码，训练目标是让匹配图文对在向量空间靠近（InfoNCE 对比损失）。[`openai__clip-icml-2021.pdf`] 是这一范式的奠基论文。

```
"小狗在沙滩跑" → Text Encoder → text_vec (768d)
图片         → Image Encoder → image_vec (768d)
                              ↓ cosine sim
                     InfoNCE 对比损失训练
```

CLIP 的工程优势：训练/推理时两塔独立，文档向量可离线预编码，ANN 索引成熟（HNSW/IVF-PQ 直接可用）。劣势：表达力受限于对比学习对齐，没有深层融合；对图中具体物体/属性的理解弱（学到的是"整体语义"）。CLIP 文本侧只支持 77 token，长文必须切分或换长文 embedding 模型 [`lakehouse-wiki__multimodal-embedding.md` §Long Text Limitations]。

#### 第二代：SigLIP 与规模友好

[`google__siglip2-arxiv-2025.pdf`]：SigLIP 把 InfoNCE 的 softmax 对比损失换成 sigmoid 损失。核心收益：不需要全局 batch 内的负样本配对，每对图文独立判断，对超大规模训练（batch size 数十万）友好。SigLIP 2 (2025) 进一步在评测集上的细粒度对齐质量超过 CLIP。

[`lakehouse-wiki__multimodal-embedding.md` §Mainstream Model Families]：SigLIP 在 2024+ 成为生产首选之一，对齐质量高于 CLIP，且训练规模化更容易。生态上仍在追赶 CLIP（OpenCLIP 库的覆盖仍最广）。

#### 第三代：ColBERT late-interaction → ColPali / ColQwen

[`stanford__colbert-sigir-2020.pdf`]：ColBERT 提出 late-interaction——query 与 doc 各自保留**多个 token 级向量**（而非压缩成单向量），检索时做 token 级 MaxSim 聚合。每个 query token 找到 doc 中相似度最高的 token，所有 query token 的最大相似度求和得到最终分数。

[`illuin__colpali-readme.md`]：ColPali 把 ColBERT 的思想搬到视觉文档检索：用 PaliGemma-3B 的 ViT 输出 patches 作为多向量表示，每页文档产生 ~768 个 patch 向量，query token 与所有 patch 做 MaxSim。关键收益：**绕过 OCR + layout 识别的脆弱流水线**——一个模型同时吃文本与视觉布局，PDF/扫描件/图表直接送进 VLM 出 embedding。

```
query:  [tok_1, tok_2, ..., tok_m]         (m × d)
doc:    [patch_1, patch_2, ..., patch_k]    (k × d, k≈768)

score = Σ_i max_j sim(query_tok_i, doc_patch_j)    # MaxSim
```

ColQwen2 / ColQwen2.5 是 ColPali 思想在 Qwen2-VL / Qwen2.5-VL 上的实现，支持动态分辨率；ViDoRe leaderboard 上 ColQwen2-v1.0 得 89.3、ColQwen2.5-v0.2 得 89.4 [`illuin__colpali-readme.md` §List of ColVision models]。代价是索引规模放大——每个对象不再是 1 个向量而是 k 个向量（k≈768），存储与计算成本是单塔的 10-100x。

#### 三代模型对比

| 模型 | 架构 | 向量/对象 | 索引成本 | 精度 | 典型场景 |
|------|------|----------|----------|------|---------|
| CLIP | 双塔 | 1 | 低 | 中 | 通用图文搜索 |
| SigLIP | 双塔 (sigmoid) | 1 | 低 | 中高 | CLIP 升级版 |
| ColBERT | late-interaction | ~数十 token | 中 | 高 | 文本 RAG |
| ColPali/ColQwen | late-interaction 视觉 | ~768 patch | 高 | 最高 | PDF/扫描件 RAG |

### 2. Hybrid Search：BM25 + Dense 融合

[`lakehouse-wiki__hybrid-search.md`] 的核心论断：**纯 Dense 漏关键词、纯 BM25 漏语义**。BEIR benchmark 上纯 dense NDCG@10 平均 0.47、纯 BM25 0.43、Hybrid 0.52-0.55、Hybrid+Rerank 0.58-0.62——Hybrid 比 single-path 提升 5-8 点，加 Rerank 再提升 5-7 点 [`lakehouse-wiki__hybrid-search.md` §Performance Numbers]。

典型失败场景：查询 `"HNSW M 参数的调优建议"`——纯 dense 召回泛泛的 ANN 文章，BM25 直接命中"HNSW M 参数"的精确文档；查询错误码 `"ERR_42389"`——dense 完全随机（错误码不在 embedding 训练集），BM25 字面精确命中。

三种融合策略（按生产成熟度排序）：

#### RRF (Reciprocal Rank Fusion)

[`lakehouse-wiki__hybrid-search.md` §RRF] 公式 `score(d) = Σ 1/(k + rank_s(d))`，k 通常取 60。只用 rank 不用 score，跨模态/跨系统都鲁棒。**生产默认首选**——零参数、对不同检索器分数分布差异不敏感。

```python
def rrf(rankings: list[list[str]], k: int = 60) -> list[tuple[str, float]]:
    scores = defaultdict(float)
    for ranking in rankings:
        for rank, doc_id in enumerate(ranking):
            scores[doc_id] += 1 / (k + rank + 1)
    return sorted(scores.items(), key=lambda x: -x[1])
```

劣势：丢失信号强度——rank=1 vs rank=2 的差异只有 1/61 vs 1/62，无法体现"明显更相关"。

#### Weighted Linear Fusion

`final_score = α · norm(dense_score) + (1-α) · norm(sparse_score)`，α 常取 0.5-0.7 [`lakehouse-wiki__hybrid-search.md` §Weighted Linear]。**必须做归一化**（Min-Max / Z-score），否则 dense 与 sparse 的 score 分布差异会让融合结果失真。上限比 RRF 高，但需调 α 且分数分布漂移时要重标定。

#### Learned Fusion (LTR)

把融合当作 learning-to-rank 问题，输入特征包括 dense_score、sparse_score、doc_length、freshness、clicks_ctr 等，训练 LightGBM/XGBoost [`lakehouse-wiki__hybrid-search.md` §Learned Fusion]。上限最高，但需标注数据持续迭代——通常是大厂搜索团队的方案。

#### 多模融合 5 类

[`lakehouse-wiki__multimodal-retrieval-patterns.md` §Multimodal Fusion Strategies] 把多模场景的融合策略归纳为 5 类：RRF、Weighted Sum、Score Normalization、Query-Aware Fusion（按 query 模态动态加权）、Rerank Fusion（全部送 Cross-Encoder 精排）。多模场景下不同 route 的 score 尺度差异极大（CLIP cosine vs BM25 vs CLAP），RRF 因不依赖 score 尺度成为多模默认。

### 3. Rerank：Cross-Encoder 精排

[`lakehouse-wiki__rerank.md`]：recall 与 rerank 的本质区别是 **Bi-Encoder vs Cross-Encoder**。recall 阶段 query 与 doc 独立编码（向量可预计算），rerank 阶段 query 与 doc 拼接 `[CLS] query [SEP] doc [SEP]` 一起过 Transformer，所有 attention 头交互，输出一个 relevance score。

代价：100 个候选 doc 就要跑 100 次 Cross-Encoder，比 Bi-Encoder 慢 100-1000x。所以两阶段架构是必然——recall 把百万级候选缩到 50-200，rerank 再精排到 5-10。

| 阶段 | 范围 | 模型 | 延迟 |
|------|------|------|------|
| Recall | 百万-千万候选 | Bi-Encoder (便宜) | 1-20ms |
| Rerank | 50-200 候选 | Cross-Encoder (贵) | 50-500ms |

主流模型族：bge-reranker（开源 SOTA，base/large/v2-m3/v2-gemma）、Cohere Rerank 3（云 API）、Jina Reranker v2（开源+API）、LLM-as-Reranker（RankGPT 等）[`lakehouse-wiki__rerank.md` §Model Family]。bge-reranker-v2-gemma (2B) 在 BEIR 子集上比纯 Dense 平均 +9 NDCG@10。

延迟控制公式：`rerank_latency = N_candidates × model_forward_time`。优化方向：减少候选数（200→50）、用更小模型（large→base）、batch 处理、INT8 量化（降 30-50%）、多卡并行。

黄金比例经验值：实时 RAG 用 recall Top20-30 → rerank Top5；标准 RAG 用 recall Top50-100 → rerank Top10；离线分析可 Top200-500 → rerank Top10。

### 4. 检索粒度决策三角

[`lakehouse-wiki__retrieval-granularity.md`] 强调：**"检索什么单位比选 HNSW 还是 IVF 更重要"**——粒度错了任何 ANN 都救不回来。粒度是硬设计，索引建好后改粒度意味着重新切分 + 重算 embedding + 重建索引，10 亿级 embedding 重算可能要 GPU-month。

粒度 × 模态矩阵：

| 模态 | 可选粒度 |
|------|---------|
| 文本 | Document / Section / Paragraph / Sentence / Token |
| 图像 | 整图 / Patch grid (14×14) / ROI (检测后) |
| 视频 | 整段 / Shot / 关键帧 / 帧 / 时间段 |
| 音频 | 整段 / 说话人段 / 句子 (ASR) / 时间段 |
| 文档 (PDF/PPT) | 文件 / 页 / Block / 图文对 / 表格 |

权衡三角：召回质量 vs 索引规模 vs rerank 成本。粗粒度难定位但索引小、rerank 便宜；细粒度精确定位但索引爆炸、rerank 贵。

两种生产范式：

- **范式 A：粗粒度 + rerank 精排**——索引整文档/整视频，stage 1 粗召回 Top100 文档，stage 2 rerank 或 LLM 二阶段定位具体段落/帧。适用于索引预算紧、文档级召回解决 80% 问题的场景。
- **范式 B：细粒度 + 高质量召回**——直接索引段落/shot/帧级，stage 1 直出精确单位 Top10。适用于质量要求极高、索引预算充足、需精确定位时间戳的场景。

业务对齐原则：用户问"哪一页"就索引到页级；问"哪一段"就索引到段落级——粒度与用户问题形式错位会让 UI 展示混乱 [`lakehouse-wiki__retrieval-granularity.md` §Business Alignment]。

### 5. 多模检索 6 种架构模式

[`lakehouse-wiki__multimodal-retrieval-patterns.md` §6 Architecture Patterns]：

```mermaid
graph TD
    A[Pattern A 同模检索<br/>text→text / image→image]
    B[Pattern B 跨模 text→image<br/>CLIP 双塔]
    C[Pattern C 统一空间<br/>ImageBind / LanguageBind]
    D[Pattern D 多路分模召回<br/>每模独立列+ANN→RRF]
    E[Pattern E 多向量 ColBERT/ColPali<br/>late-interaction]
    F[Pattern F 多阶段 rerank<br/>B/D粗召回→VLM精排]
    A --> F
    B --> F
    D --> F
    E -.高成本高精度.-> F
    style D fill:#e8f5e9
    style F fill:#fff3e0
```

| 模式 | 描述 | 优势 | 局限 |
|------|------|------|------|
| A 同模检索 | 单模态单 embedding 单 ANN | 最简单可靠 | 不能跨模 |
| B 跨模 text→image | CLIP 文本塔查图像塔 | 最常见多模 | 文本侧主导、视觉细节弱 |
| C 统一空间 | ImageBind 类全模统一 | any→any 检索 | 非图文对齐质量弱、非生产默认 |
| D 多路分模召回 | 每模独立列+ANN→融合 | **生产默认** | 需 score 归一 + 模态配额 |
| E 多向量 late-interaction | ColBERT/ColPali | 精度最高 | 索引 ×N、存储计算贵 |
| F 多阶段 rerank | B/D 粗召回→VLM 精排 | 通用增强 | rerank 延迟 50-500ms |

**生产推荐组合**：Pattern D（多路分模召回） + Pattern F（多阶段 rerank）作为默认；高质量文档检索场景用 Pattern E（ColPali）；同模纯文本 RAG 用 Pattern A。

### 6. 端到端 RAG 流水线

```mermaid
graph LR
    Q[User Query] -> ENC[Dense Encoder<br/>BGE/SigLIP]
    Q -> TOK[Tokenizer/Analyzer<br/>jieba/ik]
    ENC -> ANN[Dense ANN<br/>HNSW/IVF-PQ]
    TOK -> BM[BM25/SPLADE<br/>Inverted Index]
    ANN -> TOP100[Dense Top100]
    BM -> TOP100S[Sparse Top100]
    TOP100 --> RRF[RRF Fusion<br/>k=60]
    TOP100S --> RRF
    RRF -> TOP50[Fusion Top50]
    TOP50 -> RERANK[Cross-Encoder<br/>bge-reranker-large]
    RERANK -> TOP10[Top10]
    TOP10 -> LLM[LLM<br/>生成回答]
    style RRF fill:#e8f5e9
    style RERANK fill:#fff3e0
```

[`lakehouse-wiki__hybrid-search.md` §Latency Breakdown]：典型延迟——dense encode 20-50ms、dense ANN 5-20ms、sparse search 10-30ms、merge ~1ms、rerank(10 docs) 50-100ms，**总 100-200ms**。Rerank 是延迟瓶颈，整体延迟由候选数 × 模型 forward 时间决定。

### 7. 多模 embedding 列存布局

[`lakehouse-wiki__multimodal-embedding.md` §Storage Form on the Lake] 给出的生产典型多模表 schema：

```sql
CREATE TABLE multimodal_assets (
  asset_id     BIGINT,
  kind         STRING,                  -- image / video / audio / text
  raw_path     STRING,
  caption      STRING,
  tags         ARRAY<STRING>,
  clip_vec     VECTOR<FLOAT, 512>,      -- CLIP 跨模空间
  text_vec     VECTOR<FLOAT, 1024>,     -- BGE/Jina 长文
  audio_vec    VECTOR<FLOAT, 512>,      -- CLAP 音频
  ocr_text     STRING,                  -- OCR 抽取 → BM25 路径
  embedding_model_version STRING,       -- 必备，便于升级
  ocr_model_version       STRING,
  ts           TIMESTAMP
) USING iceberg
PARTITIONED BY (kind, bucket(16, asset_id));
```

关键生产经验：**多个 embedding 列共表 + 模型版本字段**，不是"一个 clip_vec 列搞定一切"。每条数据按其 kind 选择性填某几列，未填的为 NULL；embedding 模型升级时新版本走新列，老列保留以备回归。

## 陷阱与边界

1. **CLIP 文本侧 77 token 上限**：长文档塞进 CLIP 文本侧会被截断，embedding 质量崩坏。生产做法：长文用 BGE/Jina 独立列，CLIP 只做短 caption [`lakehouse-wiki__multimodal-embedding.md` §Long Text Limitations]。
2. **预处理一致性是头号生产坑**：训练 224×224 推理 512×512、用 ImageNet 归一化但模型要 OpenAI 归一化、EXIF 旋转未处理、CMYK/灰度图当 RGB——任一不一致都让 embedding 质量崩。生产 pipeline 必须用模型配套 processor 并加 sampled validation [`lakehouse-wiki__multimodal-embedding.md` §Preprocessing Consistency]。
3. **多路召回的模态不平衡**（Pattern D Failure）：text route 返回 Top10 全是文本对象，image route 0 张图。原因：两路 score 分布不同尺度，融合被一路主导。对策：score 归一化 + RRF + 每模态配额 [`lakehouse-wiki__multimodal-retrieval-patterns.md` §Failure Modes]。
4. **Pattern E 索引爆炸**：ColPali 每个对象 ~768 向量，10 亿文档 = 7680 亿向量，存储与计算都不可承受。生产只对高质量/罕见场景用 Pattern E，默认走 Pattern D [`lakehouse-wiki__multimodal-retrieval-patterns.md` §Failure Modes]。Token pooling 可降 66.7% 向量但保留 97.8% 性能 [`illuin__colpali-readme.md` §Token pooling]。
5. **不要在 Quality-critical 场景跳过 rerank**：[`lakehouse-wiki__rerank.md` §Pitfalls] 明确说"不加 rerank 是 RAG 性能失败的最常见原因"——调任何东西之前先加 rerank。
6. **粒度一旦定下迁移成本极高**：上线前必须用 Golden Set 比较不同粒度，否则上线后才发现错了已无法回头 [`lakehouse-wiki__retrieval-granularity.md` §Migration Cost]。
7. **ImageBind 类统一空间不要生产化**：非图文模态对齐质量比图文弱一个数量级，研究可以，生产风险高 [`lakehouse-wiki__multimodal-embedding.md` §Things Not to Attempt]。

## 参考文献

- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/multi-modal/openai__clip-icml-2021.pdf` [clip-icml-2021]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/multi-modal/google__siglip2-arxiv-2025.pdf` [siglip2-arxiv-2025]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/multi-modal/stanford__colbert-sigir-2020.pdf` [colbert-sigir-2020]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/multi-modal/illuin__colpali-arxiv-2024.pdf` [colpali-arxiv-2024]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/multi-modal/illuin__colpali-readme.md` [colpali-readme]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__multimodal-embedding.md` [wiki-multimodal-embedding]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__multimodal-retrieval-patterns.md` [wiki-multimodal-patterns]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__hybrid-search.md` [wiki-hybrid-search]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__rerank.md` [wiki-rerank]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__retrieval-granularity.md` [wiki-retrieval-granularity]

<div style="page-break-after: always;"></div>

# Module 17 · 五大业务流实战

## 开篇 Why

前面 16 个模块拆解了从物理存储到向量检索的所有构件，但架构师真正的考验是把它们组装成端到端业务流。本模块用 5 个工业级流水线把整个生态串起来：CDC 入湖（OLTP → 湖）、BI 查询（湖 → OLAP）、流批统一（Paimon changelog → Iceberg）、RAG on Lake（湖 → LLM）、多模搜索（多模 → 跨模检索）。每个流给出 Mermaid 架构图、关键代码/SQL、参数调优、常见坑——这是从"会用某个组件"到"能交付业务"的关键一跃。

## 流一：CDC 入湖（Debezium / Kafka → Iceberg / Paimon）

### 业务场景

业务库（MySQL/PG）的变更需要实时同步到数据湖，供下游 BI、特征工程、AI 训练使用。要求：变更不丢不重（exactly-once）、延迟秒级、schema 演化跟随源端。

### 架构图

```mermaid
graph LR
    MySQL[(MySQL<br/>binlog)] --> DBZ[Debezium Connector<br/>Kafka Connect]
    PG[(PostgreSQL<br/>WAL logical)] --> DBZ
    DBZ -->|change event<br/>JSON/Avro| Kafka[Kafka<br/>topic=server.db.table]
    Kafka --> FL[Flink SQL Job<br/>消费 + 转换]
    FL -->|exactly-once sink| ICE[Iceberg Table<br/>partition=dt]
    FL -->|or Paimon sink| PAM[Paimon Table<br/>primary-key table]
    ICE -.小文件合并.-> MAINT[Maintenance<br/>rewriteDataFiles]
    style DBZ fill:#e8f5e9
    style FL fill:#fff3e0
    style ICE fill:#e3f2fd
```

### 关键机制

**Debezium 捕获变更** [`debezium__architecture.html`]：MySQL connector 用客户端库访问 binlog；PostgreSQL connector 读 logical replication stream（logical decoding）。每个变更事件含 before/after/source metadata（含 LSN/binlog position、txid、ts_ms），用于下游幂等与断点续传。默认一张表对应一个 Kafka topic，topic 名 = `server.db.table`，可用 Topic Routing SMT 重路由。

**初始快照** [`debezium__features.html` §Snapshots]：connector 启动时若 binlog/WAL 已被源端 GC，需先做 initial snapshot 再切换到流式消费。生产推荐 incremental snapshot——可在运行中触发，避免全库锁。

**Kafka 传输**：change event 序列化优先用 Avro（schema 在 Schema Registry 注册，下游 Flink 反序列化更稳）；JSON 简单但 schema 演化时易出问题。Topic 分区数 ≥ Flink sink 并行度，避免 rebalance。

**Flink exactly-once sink** [`apache-flink__iceberg-connector.html`]：FlinkSink `forRowData(input).append()` 写 Iceberg，依赖 Flink checkpoint 机制实现 exactly-once——checkpoint barrier 对齐时把待提交的 DataFile 元数据原子写入 Iceberg manifest。Checkpoint 间隔通常 1-5 分钟，太短产生小文件、太长增加故障恢复时数据重放成本。

### 关键 SQL/代码

```sql
-- Paimon 主键表（接收 CDC upsert）
CREATE TABLE paimon_cdc.orders (
  order_id BIGINT PRIMARY KEY NOT ENFORCED,
  user_id BIGINT,
  amount DECIMAL(10,2),
  status STRING,
  op_time TIMESTAMP(3),
  dt STRING
) WITH (
  'connector' = 'paimon',
  'path' = 's3://bucket/warehouse/orders',
  'changelog-producer' = 'lookup',     -- input/lookup/full-compaction
  'merge-engine' = 'deduplicate',      -- 或 first-row / aggregation
  'file.format' = 'parquet',
  'bucket' = '4'
);

-- Flink SQL 从 Kafka Debezium JSON 读 CDC 写 Paimon
INSERT INTO paimon_cdc.orders
SELECT
  CAST(data.order_id AS BIGINT) AS order_id,
  CAST(data.user_id AS BIGINT) AS user_id,
  CAST(data.amount AS DECIMAL(10,2)) AS amount,
  data.status,
  TO_TIMESTAMP(data.op_time) AS op_time,
  DATE_FORMAT(TO_TIMESTAMP(data.op_time), 'yyyy-MM-dd') AS dt
FROM kafka_dbz_orders
WHERE source.db = 'shop' AND source.table = 'orders';
```

Paimon 的 `changelog-producer` [`apache-paimon__spec-overview.html` §Terms] 是关键参数：

- `input`：直接用 Flink 输入的 CDC 记录（+I/-D/-U/+I），下游消费 changelog 文件即可。零额外开销但要求上游是真 CDC。
- `lookup`：commit 时 lookup 上一次状态生成完整 changelog（before+after），开销中等，最常用。
- `full-compaction`：在 full compaction 时 diff 出 changelog，开销最低但延迟最大（依赖 compaction 频率）。

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| Flink checkpoint 间隔 | 1-5 min | 太短小文件、太长恢复重放成本 |
| `target-file-size-bytes` | 256-512 MB | Iceberg rewriteDataFiles 目标 [`iceberg__maintenance.html` §compact-data-files] |
| `min-input-records-per-file` | 10000+ | Paimon 小文件避免 |
| `changelog-producer` | lookup | 平衡延迟与开销 |
| Kafka 分区数 | ≥ Flink sink 并行度 | 避免 rebalance + 空 topic 分区 |
| Debezium `snapshot.mode` | `incremental` | 不锁全表 |

### 常见坑

1. **小文件爆炸**：流式 sink 默认每次 checkpoint 写一批 data file，1 分钟一次 = 1440 文件/天/partition。必须有定时 `rewriteDataFiles` 合并 [`iceberg__maintenance.html`]——把小于 target-size 的文件 bin-pack 合并，建议 5-10MB 阈值触发。
2. **exactly-once 不等于 ordered**：Flink checkpoint 对齐后 sink 是 exactly-once，但同一 key 的多次变更可能在 checkpoint 内被 deduplicate/merge，下游看到的是最终态而非每次中间态——若要 changelog 流必须用 Paimon changelog-producer 而非 Iceberg append-only。
3. **schema 演化未跟上**：MySQL 加列后 Debezium 自动传播，但 Paimon/Iceberg 表 schema 未同步会报字段缺失。需用 ALTER TABLE 跟进；推荐 Avro + Schema Registry 自动 forward/backward 兼容。
4. **PostgreSQL logical decoding 插件选错**：`pgoutput` 是 PG10+ 默认但需 `replica_identity=full` 才能取 before；`wal2json` 老插件兼容性好但已不推荐新部署。

## 流二：BI 查询（Trino / StarRocks on Iceberg）

### 业务场景

数据已落 Iceberg，下游 BI 工具（Superset/Tableau/Looker）发起联邦 SQL 查询——典型为漏斗分析、留存分析、跨表 JOIN。要求秒级返回、隐藏 partition 演化、跨 catalog 联邦。

### 架构图

```mermaid
graph LR
    BI[BI Tool<br/>Superset] -->|JDBC| TRINO[Trino Coordinator]
    BI -.或.-> SR[StarRocks FE]
    TRINO -->|scan planning| CAT[REST Catalog<br/>Polaris/Unity]
    SR --> CAT
    CAT -->|manifest| ICE[(Iceberg<br/>data files on S3)]
    TRINO -->|worker scan| ICE
    SR -->|worker + 本地 cache| ICE
    TRINO -.联邦.-> PG[(PostgreSQL)]
    TRINO -.联邦.-> MYSQL[(MySQL)]
    style TRINO fill:#e8f5e9
    style SR fill:#fff3e0
    style CAT fill:#e3f2fd
```

### 关键机制

**Trino + Iceberg 联邦**：Trino 通过 `iceberg` connector 拿到 manifest 后做 scan planning——基于 manifest 的 partition 值与 file-level stats 做谓词下推，跳过不需要的 data file。Metadata cache 缓存 manifest 减少对象存储 round-trip。联邦通过 `catalog.schema.table` 直接跨源 JOIN（PostgreSQL + Iceberg + MySQL）。

**StarRocks + Iceberg 数据缓存**：StarRocks 作为 MPP OLAP，对 Iceberg 的访问同样先做 scan planning，但额外做两件事：(1) **locality 调度**——优先把 scan task 调度到持有 data file 副本的 BE 节点（同机柜对象存储或本地 NVMe cache）；(2) **向量化执行**——Native engine 用 SIMD 批量处理列数据，配合 data cache（64MB-1GB block）减少远程读。StarRocks 对比 Trino 在聚合查询上常快 3-10x。

### 关键 SQL

```sql
-- Trino: 跨源联邦查询 Iceberg + PostgreSQL
SELECT
  o.order_id, o.amount, u.user_name, u.region
FROM iceberg.shop.orders o
JOIN pg.users u ON o.user_id = u.user_id
WHERE o.dt BETWEEN DATE '2026-06-01' AND DATE '2026-06-30'
  AND u.region = 'CN-BJ';

-- StarRocks: 物化视图加速 Iceberg
CREATE MATERIALIZED VIEW mv_orders_daily
DISTRIBUTED BY HASH(dt) BUCKETS 8
REFRESH ASYNC EVERY 1 HOUR
AS
SELECT dt, user_id, COUNT(*) AS cnt, SUM(amount) AS total
FROM iceberg.shop.orders
GROUP BY dt, user_id;

-- 查询时直接命中物化视图
SELECT dt, SUM(total) FROM mv_orders_daily WHERE dt >= '2026-06-01' GROUP BY dt;
```

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| Trino `iceberg.metadata-cache-ttl` | 1h | manifest 缓存 |
| Trino `iceberg.max-partitions-per-scan` | 1000 | 防过大 scan |
| StarRocks `iceberg_cache` | 64GB+ | data cache 提速重复 scan |
| StarRocks 物化视图 | 异步 1h 刷新 | 复杂聚合预计算 |
| `rewriteManifests` | 每日 | 让 manifest 与查询谓词对齐 [`iceberg__maintenance.html` §rewrite manifests] |

### 常见坑

1. **scan planning 慢**：metadata 文件层级太深（manifest 多但小）导致 planning 数秒。`rewriteManifests` 按第一分区字段重组 data file → manifest 映射 [`iceberg__maintenance.html` §rewrite manifests]。
2. **Trino 联邦 JOIN 性能差**：跨源 JOIN 默认 broadcast，大表会 OOM。改用 colocated JOIN（同 partition key）或拆成两阶段。
3. **StarRocks 数据缓存命中率低**：partition 漂移（每天新 partition）让 cache 失效，需配合物化视图或调整 cache 淘汰策略。
4. **隐藏 partition 不生效**：Iceberg 的 hidden partitioning 依赖 transform（如 `days(ts)`），BI 工具直接 `WHERE ts = '2026-06-15'` 不会被识别。需用 `WHERE ts >= DATE '2026-06-15' AND ts < DATE '2026-06-16'` 形式。

## 流三：流批统一（Flink + Paimon changelog → Iceberg）

### 业务场景

实时流处理（Flink）产出的 changelog 需要与历史批数据合并，下游既要实时 dashboard 又要离线训练。传统 Kappa 架构靠重放 Kafka，问题是历史窗口太长（一年回放要几小时）；Paimon changelog 直接落湖 → Iceberg 接收重放，实现"流批一表"。

### 架构图

```mermaid
graph LR
    KAFKA[Kafka changelog] -->|Flink CDC| PAM[Paimon 表<br/>changelog-producer=lookup]
    PAM -->|changelog file| STREAM[流读<br/>实时 dashboard]
    PAM -->|snapshot| BATCH[批读<br/>Iceberg 镜像表]
    BATCH --> ICE[Iceberg<br/>接收重放]
    PAM -.快照导出.-> ICE
    ICE --> DV[Deletion Vector<br/>row-level update]
    ICE --> TRAIN[ML 训练<br/>time-travel]
    style PAM fill:#e8f5e9
    style ICE fill:#e3f2fd
    style DV fill:#fff3e0
```

### 关键机制

**Paimon changelog-producer** [`apache-paimon__spec-overview.html` §Terms]：Paimon 主键表 commit 时除了写 data file 还写 changelog file（含 +I/-D/-U 记录），下游 Flink/Paimon 流读 changelog 即可获得 CDC 流，无需重放 Kafka。三种 producer：`input`（用上游 CDC）、`lookup`（commit 时 lookup 历史）、`full-compaction`（compaction 时 diff）。

**Iceberg 接收 changelog 重放**：把 Paimon 的 changelog 当 CDC 流再 sink 到 Iceberg，Iceberg 用 row-level update + deletion vector 物化。Iceberg v3 引入 deletion vector——把被删行的 row position 写入 deletion vector（Puffin 文件），scan 时跳过，避免重写整个 data file。

**流批一表**：同一份数据，Paimon 流读（changelog file）→ 实时 dashboard；Paimon snapshot 批读 → 训练数据；或导出到 Iceberg 作为 BI 主线表。两边读写一致。

### 关键 SQL

```sql
-- Paimon 主键表带 changelog-producer
CREATE TABLE paimon_stream.user_events (
  event_id BIGINT PRIMARY KEY NOT ENFORCED,
  user_id BIGINT,
  event_type STRING,
  ts TIMESTAMP(3),
  dt STRING
) WITH (
  'changelog-producer' = 'lookup',
  'merge-engine' = 'deduplicate',
  'bucket' = '4',
  'file.format' = 'parquet'
);

-- Flink 流读 Paimon changelog 实时计算
INSERT INTO realtime_dashboard.da
SELECT user_id, COUNT(*) AS cnt, MAX(ts) AS last_seen
FROM paimon_stream.user_events /*+ OPTIONS('scan.mode'='from-snapshot') */
GROUP BY user_id, TUMBLE(ts, INTERVAL '1' MINUTE);

-- Flink 把 changelog 写到 Iceberg（接收重放）
INSERT INTO iceberg_mirror.user_events
SELECT * FROM paimon_stream.user_events /*+ OPTIONS('scan.mode'='from-snapshot-full') */;
```

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| `changelog-producer` | lookup | 平衡延迟与开销 |
| `scan.mode` | from-snapshot | 流读从指定 snapshot 开始 |
| Iceberg `write.distribution-mode` | hash | 同 key 同 writer 减少 merge |
| Iceberg deletion vector | 开启 | row-level update 不重写文件 |
| Flink source `scan.snapshot-id` | 上次 commit | 增量续读 |

### 常见坑

1. **changelog 不完整**：`changelog-producer=input` 但上游只是 append 流（无 -D/-U），下游看到只有 +I 无法做 CDC 聚合。改 `lookup` 或确保上游真 CDC。
2. **Iceberg row-level update 慢**：deletion vector 减少 rewrite 但 scan 时仍需 join，索引列密集更新场景需配合维护任务清理过期 DV。
3. **流批不一致**：流读的是 changelog file（含中间态），批读的是 snapshot（最终态），两边语义不同。下游聚合若是非幂等的（如 count distinct）需明确区分流/批口径。
4. **bucket 数影响并行度**：Paimon bucket 数决定写并行度上限，太少限制吞吐，太多 manifest 膨胀。经验：单 bucket 1-10GB 数据。

## 流四：RAG on Lake（Hybrid Search + Rerank + Time-travel corpus）

### 业务场景

企业知识库（文档、Wiki、工单）入湖后，LLM 通过 RAG 检索增强回答用户问题。要求：检索召回率高、答案有 grounding、可回归测试（用上周语料回答今天的问题以验证 prompt/模型变化）。

### 架构图

```mermaid
graph LR
    USER[用户问题] --> ENC[Query Encoder<br/>BGE-large]
    USER --> TOK[Tokenizer<br/>jieba]
    ENC --> ANN[Dense ANN<br/>LanceDB IVF-PQ]
    TOK --> BM[BM25<br/>Tantivy/ES]
    ANN --> TOP100[Dense Top100]
    BM --> TOP100S[Sparse Top100]
    TOP100 --> RRF[RRF k=60]
    TOP100S --> RRF
    RRF --> TOP50[Top50]
    TOP50 --> RERANK[bge-reranker-large]
    RERANK --> TOP10[Top10]
    TOP10 --> LLM[LLM 生成]
    LANCE[(LanceDB<br/>time-travel v8)] -.版本.-> ANN
    LANCE -.版本.-> BM
    style RRF fill:#e8f5e9
    style RERANK fill:#fff3e0
    style LANCE fill:#e3f2fd
```

### 关键机制

**向量存储** [`lance__readme.md` + `lance-format-table`]：用 LanceDB（或 Iceberg + Puffin 装向量 blob）存向量与原文。LanceDB 的优势是 first-class index + time-travel——同一张表多个版本对应不同语料快照，挂载 `version=8` 即用上周语料做检索。

**Hybrid Search** [`lakehouse-wiki__hybrid-search.md`]：BM25 + Dense 并行检索，RRF 融合。`score(d) = Σ 1/(k + rank_s(d))`，k=60。LanceDB 原生支持 hybrid query：

```python
import lancedb
db = lancedb.connect("s3://bucket/rag.lance")
table = db.open_table("docs", version=8)  # time-travel 到上周语料

results = (table.search(query_type="hybrid")
                .vector(query_vec)        # Dense (BGE-large 1024d)
                .text(query_text)         # BM25 (Tantivy FTS index)
                .limit(50)
                .to_pandas())
```

**Rerank** [`lakehouse-wiki__rerank.md`]：50 候选送 bge-reranker-large Cross-Encoder，输出 Top10 给 LLM。延迟预算 50-100ms。

**Time-travel corpus**：训练语料更新后想验证 prompt 变化对答案的影响，需控制变量——用上周 v8 语料回答今天的问题。LanceDB 挂 `version=8` 即可，无需重新部署。

### 关键代码

```python
from FlagEmbedding import FlagReranker
import lancedb

reranker = FlagReranker('BAAI/bge-reranker-large', use_fp16=True)

def rag_answer(query: str, corpus_version: int = 8) -> str:
    db = lancedb.connect("s3://bucket/rag.lance")
    table = db.open_table("docs", version=corpus_version)

    # Stage 1: hybrid recall
    candidates = (table.search(query_type="hybrid")
                       .vector(bge_encode(query))
                       .text(query)
                       .limit(50)
                       .to_pandas())

    # Stage 2: rerank
    pairs = [[query, c.content] for _, c in candidates.iterrows()]
    scores = reranker.compute_score(pairs)
    top10 = sorted(zip(candidates.iterrows(), scores), key=lambda x: -x[1])[:10]

    # Stage 3: LLM
    context = "\n\n".join([c.content for _, c in top10])
    return llm.generate(f"基于以下材料回答问题:\n{context}\n\n问题: {query}")
```

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| Dense candidate | Top100 | 召回要广 |
| Sparse candidate | Top100 | BM25 几乎零成本 |
| RRF k | 60 | 业界默认 |
| Rerank 候选数 | 50 | A100 上 bge-large ~80ms |
| Rerank TopK | 10 | 喂 LLM |
| Vector dim | 1024 | BGE-large |
| IVF num_partitions | √N | N = 总向量数 |

### 常见坑

1. **不加 rerank** [`lakehouse-wiki__rerank.md` §Pitfalls]：RAG 性能失败首因。任何调优前先加 rerank。
2. **dense + sparse 分数没归一化** [`lakehouse-wiki__hybrid-search.md` §Pitfalls]：直接相加结果失真，必须用 RRF 或先 Min-Max。
3. **time-travel 误用**：挂 `version=8` 但向量索引也在 v8 之后建——索引不会跨版本回滚，需确保 v8 当时已建好索引。
4. **embedding 模型版本漂移**：v8 时用 BGE-v1，v15 升级到 BGE-v2，两版本向量不可比。必须保留 v8 时所用模型版本字段。

## 流五：多模搜索（图/视频 embedding + 元数据过滤 + 跨模 join）

### 业务场景

电商/媒体平台要支持"以图搜图 + 文搜图 + 多模过滤"——用户上传商品图找相似商品；或用文字描述找相关视频片段；并叠加时间/标签/价格等元数据过滤。

### 架构图

```mermaid
graph LR
    QIMG[用户上传图] --> CLIPE[CLIP Image Encoder]
    QTEXT[用户文字] --> CLIPT[CLIP Text Encoder]
    CLIPE --> VEC1[query image_vec 512d]
    CLIPT --> VEC2[query text_vec 512d]
    VEC1 --> SEARCH[LanceDB Hybrid Search]
    VEC2 --> SEARCH
    SEARCH -->|元数据过滤<br/>tag/price/time| FILTER[Pre-filter]
    FILTER --> IVF[IVF_PQ on clip_vec]
    IVF --> TOP50[Top50]
    TOP50 --> RERANK[SigLIP Cross-Encoder]
    RERANK --> TOP10[Top10]
    TOP10 --> UI[返回结果 + 跨模 join 文本 caption]
    LANCE[(Lance 多模表<br/>image+caption+clip_vec+siglip_vec+tags)] --> SEARCH
    style SEARCH fill:#e8f5e9
    style RERANK fill:#fff3e0
    style LANCE fill:#e3f2fd
```

### 关键机制

**多模 embedding 入 Lance** [`lance__readme.md`]：用 Lance 的多模表存原图 bytes + caption + 多个 embedding 列 + 元数据列，Data Evolution 让新 embedding 列（如 SigLIP 升级）零拷贝追加。

**元数据作为列存**：tags、price、created_at 作为普通列存，查询时做 SQL 过滤（pre-filter）再向量检索，避免 ANN 后过滤导致 recall 暴跌。

**跨模 join** [`lakehouse-wiki__multimodal-retrieval-patterns.md` Pattern D]：图向量 + 文本向量多路召回，RRF 融合。同表多 embedding 列，单次 query 同时走多 ANN 索引。

### 关键代码

```python
import lancedb
import pyarrow as pa

# 1. 建表（多模多 embedding 列）
db = lancedb.connect("s3://bucket/multim.lance")
schema = pa.schema([
    ("asset_id", pa.int64()),
    ("image", pa.binary()),                          # 原图 bytes
    ("caption", pa.string()),
    ("clip_vec", pa.list_(pa.float32(), 512)),       # CLIP 跨模空间
    ("siglip_vec", pa.list_(pa.float32(), 768)),     # SigLIP 升级列
    ("tags", pa.list_(pa.string())),
    ("price", pa.float32()),
    ("ts", pa.timestamp("ms")),
])
db.create_table("assets", schema=schema, mode="overwrite")

# 2. 建索引（每个 embedding 列独立 IVF_PQ）
tbl = db.open_table("assets")
tbl.create_index("clip_vec", index_type="IVF_PQ",
                 num_partitions=256, num_sub_vectors=16)
tbl.create_index("siglip_vec", index_type="IVF_PQ",
                 num_partitions=512, num_sub_vectors=32)

# 3. 跨模检索：图向量 + 文字向量 + 元数据过滤
query_img_vec = clip.encode_image(user_image)
query_text_vec = clip.encode_text("红色连衣裙")

results = (tbl.search()
              .column("clip_vec").vector(query_img_vec)        # 图→图
              .where("price < 500 AND 'red' IN tags", pre=True)  # 元数据过滤
              .limit(50)
              .to_pandas())

# 4. Rerank（SigLIP 跨模 Cross-Encoder）
from transformers import AutoModel
reranker = AutoModel.from_pretrained("google/siglip-large-patch16-384")
# ... rerank top50 → top10
```

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| CLIP dim | 512/768 | OpenCLIP / SigLIP |
| IVF num_partitions | √N | 平衡 recall 与 scan 速度 |
| PQ num_sub_vectors | 16-32 | 越大越精确、压缩率越低 |
| Pre-filter | 必须开启 | 避免 ANN 后过滤丢结果 |
| 多模融合 | RRF | 跨模分数尺度不可比 |
| Rerank | SigLIP / BLIP-2 | modality-aware [`wiki-multimodal-patterns` Pattern F] |

### 常见坑

1. **ANN 后过滤**：先做 ANN 取 Top100，再用 SQL 过滤价格/标签 → 大量真实匹配被过滤掉，recall 暴跌。改 pre-filter 让 filter 先定位候选 partition 再做 ANN。
2. **多 embedding 列分数直接相加** [`lakehouse-wiki__multimodal-retrieval-patterns.md` §Failure Modes]：CLIP cosine 与 SigLIP cosine 尺度不同，必须 RRF 或归一化。
3. **预处理不一致** [`lakehouse-wiki__multimodal-embedding.md` §Preprocessing Consistency]：训练 224×224 推理 512×512、EXIF 未处理——embedding 质量崩。用模型配套 processor。
4. **图视频帧索引爆炸**：每帧一向量让索引规模×1000。视频场景必须做 shot segmentation + 关键帧 [`wiki-retrieval-granularity` §Video]。
5. **跨模 join 没有模态配额** [`wiki-multimodal-patterns` §Pattern D Failure]：text route 主导，image route 0 命中。每模态至少返回 N 个。

## 陷阱与边界

1. **五个流不是孤立**：流一 CDC 入湖是流二 BI 的前置；流三 Paimon changelog 给流四 RAG 提供时间语料；流五多模搜索依赖流一的元数据同步。架构师设计时画总体图，避免每个流独立设计导致重复工作。
2. **小文件是流的副产品**：所有流式写入（CDC、changelog sink）都产生小文件，必须配合 `rewriteDataFiles`/`rewriteManifests`/Paimon compaction 定时任务 [`iceberg__maintenance.html`]。
3. **exactly-once 不等于低延迟**：Flink checkpoint 间隔 1 分钟 = 端到端延迟至少 1 分钟。要秒级延迟必须用更短 checkpoint（牺牲小文件）或走 Paimon 流读 changelog（不经 checkpoint 提交）。
4. **time-travel 成本**：每个版本都有 metadata 文件，老版本不 expire 会让 metadata 膨胀。生产必须定期 `expireSnapshots` 清理 N 天前快照（但训练回归测试要的快照需保留 tag）。
5. **rerank 是延迟瓶颈**：所有 RAG/多模搜索的端到端延迟 80% 在 rerank 阶段。延迟敏感场景必须控制候选数（50 内）+ 用更小 rerank 模型。

## 参考文献

- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/debezium/debezium__architecture.html` [debezium-architecture]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/debezium/debezium__features.html` [debezium-features]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/flink/apache-flink__iceberg-connector.html` [flink-iceberg-connector]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__maintenance.html` [iceberg-maintenance]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-overview.html` [paimon-spec-overview]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/paimon/apache-paimon__basic-concepts.html` [paimon-basic-concepts]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/lance/lance__readme.md` [lance-readme]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__hybrid-search.md` [wiki-hybrid-search]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__rerank.md` [wiki-rerank]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__multimodal-retrieval-patterns.md` [wiki-multimodal-patterns]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__multimodal-embedding.md` [wiki-multimodal-embedding]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__retrieval-granularity.md` [wiki-retrieval-granularity]

<div style="page-break-after: always;"></div>

# Module 18 · Time-travel + Branch 工作流

> Part VII · AI/ML 负载与业务流 · 第 4 模块
> 与上下游契约：上承 M5（湖表抽象）/M6（Iceberg v3）/M11（Catalog）/M17（业务流），下接 M19（生产化维护）。本模块回答"如何把版本管理从代码世界搬到数据世界"。

## 开篇 Why

数据工程师对 Git 的工作流耳熟能详——`branch` 隔离实验、`tag` 打标发布、`merge` 合并改动、`checkout` 回归历史状态。但数据世界长期缺失这套能力：Hive 时代的"表"等于"目录 + HMS 记录"，rename 即 commit、listing 即 snapshot，没有 lineage、没有分支、没有 tag，ETL 跑挂只能从冷备份恢复（RTO 小时级），新模型实验只能 copy 整张表浪费空间，审计只能拼 timestamp 找 snapshot。

Iceberg v2+ 在协议层引入了 **Snapshot References**（branch / tag），让一张表拥有自己的"Git 语义"。但 Iceberg 的 branch 是**单表内**的——分支只在该表的 snapshot 祖先树内分叉。Nessie 在 Catalog 层做了更高阶的抽象：跨表的 **Merkle 提交图**，让"5 张表的原子改动"成为一次 commit。两者并不互斥：Iceberg branch 是 spec 层能力，Nessie 是 Catalog 实现且兼容 Iceberg REST。

本模块拆解四块内容：(1) Iceberg time-travel 的物理基础（snapshot-id / timestamp / ancestry tree）；(2) Iceberg branch / tag 的协议字段、生命周期、与 schema 选择规则；(3) WAP（Write-Audit-Publish）audit-branch 工作流与 row lineage 的协同；(4) Nessie 的 Git-like 跨表工作流与 GC 协同陷阱。

## 主体 How

### 1. Time-travel 的物理基础：Snapshot 祖先树

Iceberg 的每一次写操作（append / rewrite / overwrite / delete）都会产生一个新 **Snapshot**，每个 Snapshot 携带 `parent_id` 字段指向前一个 Snapshot，从而形成一棵祖先树。`metadata.json` 中的 `current-snapshot-id` 是 main 分支的 HEAD，其他 branch / tag 则通过 `refs` map 各自指向自己树内的某个 snapshot [`iceberg-spec §Snapshot References`]。

```mermaid
graph BT
    S0([Snapshot 100<br/>parent=null<br/>initial]) --> S1
    S1([Snapshot 101<br/>parent=100<br/>append]) --> S2
    S2([Snapshot 102<br/>parent=101<br/>append]) --> S3
    S3([Snapshot 103<br/>parent=102<br/>compact]) --> S4
    S4([Snapshot 104<br/>parent=103<br/>append<br/>=main HEAD])

    S2 -. branch feature-xyz .-> B1([Snapshot 105<br/>parent=102<br/>experimental])
    S3 -. tag release-2024-Q4 .-> T1((tag<br/>snapshot=103))

    classDef main fill:#ddf,stroke:#33a
    classDef branch fill:#dfd,stroke:#3a3
    classDef tag fill:#fdd,stroke:#a33
    class S0,S1,S2,S3,S4 main
    class B1 branch
    class T1 tag
```

读取时指定 snapshot 有两种方式 [`lakehouse-wiki__iceberg.md` §Code Examples]：

```sql
-- 按 snapshot-id
SELECT * FROM events VERSION AS OF 1234567890;

-- 按 timestamp（engine 找到 timestamp 对应的 snapshot）
SELECT * FROM events TIMESTAMP AS OF '2024-12-01 00:00:00';

-- 增量读两个 snapshot 之间
SELECT * FROM db.events.incremental_changes(
  start_snapshot => 100,
  end_snapshot   => 200
);
```

`TIMESTAMP AS OF` 的实现：engine 在 `metadata.json` 的 snapshot 列表中按 `timestamp-ms` 字段做二分定位。spec 提醒 [`iceberg-spec §Snapshot Log`]：timestamp 与 snapshot-id 不是严格一一对应，`current-snapshot-id` 可被人为改写指向任意 snapshot（含非主线祖先），因此"按 timestamp 取 snapshot"返回的可能是某个 branch 上的 snapshot 而非 main 上的，业务校验时需要显式带 `snapshot-id` 而非只带 timestamp。

#### 1.1 不变量：append-only + 不可改写

Time-travel 能"免费"成立的前提是 **写入不修改历史**：

- 新数据文件、新 manifest、新 manifest list、新 metadata.json 都是 **idempotent append**（同名 key 已存在则不报错）
- commit 的唯一 mutator 是 Catalog 指针的 CAS（Compare-And-Swap），把 `table → metadata.json` 从 `v<N>` 切换到 `v<N+1>`
- 失败的写入产生孤儿文件，由 `expire_snapshots` + `remove_orphan_files` 兜底

这意味着：snapshot 100 一旦写入，它指向的 data file / manifest 路径永远不变。这是 time-travel、reproducible training、regression test 的物理基础。也是为什么"直接手改 Parquet 文件"会破坏 time-travel——它绕过了 metadata 链。

#### 1.2 Snapshot 字段（v3 含 row-lineage）

[`iceberg-spec §Snapshots`] 一个 snapshot 的核心字段：

| Field | Type | Description |
|---|---|---|
| `snapshot-id` | long | 全局唯一（writer 用随机正 long，需检测冲突） |
| `parent-id` | long | 父 snapshot；初始 snapshot 为 null |
| `sequence-number` | long | 单调递增的提交序号；v2+ 用于 OCC 冲突裁决 |
| `timestamp-ms` | long | commit 时间戳 |
| `manifest-list` | string | 指向 manifest list 的 URI |
| `summary` | map | 操作类型（append/overwrite/delete）、added-data-files 等 |
| `schema-id` | int | 该 snapshot 写入时的 schema 版本 |
| `[v3] first-row-id` | long | Row lineage 起始 row_id |
| `[v3] added-rows` | long | 本 snapshot 新增的行数 |
| `[v3] added-dvs` | long | 本 snapshot 新增的 DV 行数 |
| `[v3] key-id` | string | v3 Encryption Keys 引用的表级 DEK |

`first-row-id` 的继承链是 v3 row lineage 的核心：`table.next-row-id` → `snapshot.first-row-id` → `manifest_list.first_row_id` → `data_file.first_row_id` → `row._row_id`。整条链路让"任意一行在全表生命周期内的稳定标识"成为可能——这对 ML 训练样本追溯、RAG 评估的"用上周语料回答今天问题"至关重要 [`diagrams/iceberg-v3-structure-doc.md` §3]。

### 2. Branch / Tag 协议字段与生命周期

[`iceberg-spec §Snapshot References`] `metadata.json` 中的 `refs` map 维护所有 branch / tag：

```
"refs": {
  "main":          { "snapshot-id": 104, "type": "branch",
                     "min-snapshots-to-keep": 100, "max-snapshot-age-ms": "2592000000" },
  "feature-xyz":   { "snapshot-id": 105, "type": "branch",
                     "max-ref-age-ms": "604800000" },
  "release-2024-Q4":{ "snapshot-id": 103, "type": "tag" }
}
```

字段语义 [`iceberg-spec §Snapshot Reference fields`]：

| Field | 适用 type | 作用 |
|---|---|---|
| `snapshot-id` | branch / tag | 引用的 snapshot |
| `type` | 都需 | `branch` 或 `tag` |
| `min-snapshots-to-keep` | branch only | 该 branch 至少保留多少 snapshot；默认 `history.expire.min-snapshots-to-keep` |
| `max-snapshot-age-ms` | branch only | 该 branch 内单个 snapshot 最大年龄；默认 `history.expire.max-snapshot-age-ms` |
| `max-ref-age-ms` | branch / tag（除 main） | 引用本身的最大年龄；到期后 ref 被删除（snapshot 是否删除取决于是否被其他 ref 引用） |

关键不变量：
- **`main` branch 永不 expire**（spec 显式规定）
- branch 是 mutable ref（commit 新 snapshot 时 HEAD 移动），tag 是 immutable ref（指向固定 snapshot）
- branch 与 tag 都不创建 data file 副本——只是 metadata 层的"指针引用"，零拷贝

#### 2.1 Schema 选择规则（branch 用表 schema，tag 用 snapshot schema）

[`docs/iceberg/apache-iceberg__branching.html` §Schema selection] 一条容易踩坑的规则：

| 操作 | 使用的 schema | 含义 |
|---|---|---|
| 写入 branch | **表的当前 schema**（`current-schema-id`） | 即使 branch HEAD 是旧 snapshot，写入仍按最新 schema 校验 |
| 读取 branch | branch HEAD snapshot 的 schema | 看到该 branch 写入时的 schema |
| 读取 tag | tag 指向 snapshot 的 schema | 锁定历史 schema |

实例（来自官方文档）：

```sql
CREATE TABLE db.table (id bigint, data string, col float);
INSERT INTO db.table VALUES (1,'a',1.0),(2,'b',2.0),(3,'c',3.0);

-- 在当前 HEAD 创建 branch
ALTER TABLE db.table CREATE BRANCH test_branch;
SELECT * FROM db.table.branch_test_branch;  -- 3 行

-- 改表 schema：删 col 列
ALTER TABLE db.table DROP COLUMN col;

-- 读取 main：3 列变 2 列
SELECT * FROM db.table;  -- id, data
-- 读取 branch_test_branch：仍按 branch HEAD 的 schema 显示 3 列
SELECT * FROM db.table.branch_test_branch;  -- id, data, col

-- 但若往 test_branch 写：用最新表 schema（2 列）
INSERT INTO db.table.branch_test_branch VALUES (4,'d');  -- OK
INSERT INTO db.table.branch_test_branch VALUES (5,'e',5.0);  -- 报错：col 已删除
```

这条规则的意义：**branch 是"未来"的（写入按新 schema 校验），tag 是"过去"的（读取锁定历史 schema）**。如果业务需要"用上周的 schema 写数据"，应该用 tag 而非 branch。

#### 2.2 Branch / Tag DDL

[`docs/iceberg/apache-iceberg__branching.html` §Usage] + [`lakehouse-wiki__iceberg.md` §Code Examples]：

```sql
-- 创建 tag，指向 snapshot 1234，永久保留
ALTER TABLE events CREATE TAG `release-2024-12-01` AS OF VERSION 1234;

-- 创建 tag 保留 6 个月
ALTER TABLE prod.db.table CREATE TAG `EOM-01` AS OF VERSION 30 RETAIN 180 DAYS;

-- 创建 branch，从 snapshot 3 起，保留 7 天且至少 2 个 snapshot
ALTER TABLE prod.db.table CREATE BRANCH `test-branch` RETAIN 7 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS;

-- 创建 branch 从当前 HEAD
ALTER TABLE events CREATE BRANCH `feature-xyz` AS OF VERSION 1234;

-- fast-forward：把 main 推到 feature-xyz 的 HEAD
CALL system.fast_forward('db.events', 'main', 'feature-xyz');

-- 删除 branch / tag
ALTER TABLE events DROP BRANCH `feature-xyz`;
ALTER TABLE events DROP TAG `release-2024-12-01`;
```

`fast_forward` 是 Iceberg branch 合并的**唯一原生方式**——它把目标 branch 的 HEAD 指针移到源 branch 的 HEAD，不做"差异合并"（数据不像代码可以文本 merge）。如果两个 branch 都对同一 partition 写了不同 data file，fast_forward 后 main HEAD 同时持有两批 data file；冲突由 OCC 在 commit 阶段裁决（同一 snapshot-id 不能被两次 CAS 成功）。

### 3. WAP（Write-Audit-Publish）工作流

WAP 是 Iceberg branch 最经典的工程模式：**先写、再审计、最后发布**，全程在同表内完成，无需 ETL 双写。

[`docs/iceberg/apache-iceberg__branching.html` §Audit Branch]：

```sql
-- 1. 启用 WAP
ALTER TABLE db.table SET TBLPROPERTIES ('write.wap.enabled' = 'true');

-- 2. 从 snapshot 3 创建 audit-branch，保留 7 天
ALTER TABLE db.table CREATE BRANCH `audit-branch` AS OF VERSION 3 RETAIN 7 DAYS;

-- 3. 设置 spark.wap.branch 把后续写入路由到 audit-branch
SET spark.wap.branch = audit-branch;
INSERT INTO prod.db.table VALUES (3, 'c');  -- 实际写入 audit-branch，main 不变

-- 4. 在 audit-branch 上做数据质量校验
CALL system.validate_data_quality('db.table.branch_audit-branch');

-- 5a. 通过：fast-forward main 到 audit-branch HEAD
CALL catalog_name.system.fast_forward('prod.db.table', 'main', 'audit-branch');

-- 5b. 失败：什么都不做，audit-branch 7 天后自动 expire
```

WAP 的价值：
- **零数据搬运**：写入直接落到 audit-branch 的 data file，publish 只是改 main 指针
- **隔离性**：审计期间 main 仍可正常服务查询，不受污染
- **可回滚**：审计失败直接放任 branch 过期，无副作用

#### 3.1 与 Row Lineage 的协同（v3+）

v3 的 row lineage 让 WAP 进阶为"行级 lineage 可追溯"：每个 audit-branch 写入的 data file 携带 `first_row_id`，commit 时从 `table.next-row-id` 切片分配。fast-forward 后这些 row_id 在 main 中保持稳定，可以追溯到原 audit-branch 的写入事件。

[`iceberg-spec §Row Lineage`]：升级到 row lineage 后，"不同 branch 的 data file 拿到 disjoint 的 row_id 区间"——即使 fast-forward 把多个 branch 合并到 main，row_id 也不会冲突。这是 v3 对 WAP 工作流的关键加成：之前 row-level trace 必须依赖 file_path + row_position，跨 branch 后 row_position 可能错位；v3 用稳定 row_id 解决了这点。

### 4. Nessie 的 Git-like 跨表工作流

Iceberg branch 是**单表内**的。Nessie 把分支抽象到 Catalog 层，让分支跨多张表，并引入真正的"commit graph"。

#### 4.1 Merkle 提交图

[`lakehouse-wiki__nessie.md` §2] Nessie 的核心数据结构是 **Merkle Tree**：每个 commit 携带 `parent` 指针和 `operations`（对哪些 Content Key 做了什么改动），多个 commit 形成有向无环图。Branch / Tag 是指向某个 commit 的 reference。

```
Commit C  (parent=B, op=[add_table(a)])      ← main HEAD
Commit B  (parent=A, op=[update_metadata(b)])
Commit A  (root)

Commit D  (parent=B, op=[update_table(a)])  ← feature-xyz HEAD
```

切换 branch 是 O(1) 的指针操作，不像 Iceberg branch 还需要 engine 加载对应 snapshot 的 metadata。Nessie 的 branch 是 Catalog 层概念，独立于 Iceberg 的表内 branch——可以理解为"Nessie branch = 一组表的 metadata.json 指针的集合"。

#### 4.2 跨表原子提交

[`lakehouse-wiki__nessie.md` §Mechanism 2] Nessie 的核心差异化能力：

```sql
-- 一次事务涉及 3 张表
BEGIN TRANSACTION;
INSERT INTO orders ...;
UPDATE inventory ...;
DELETE FROM sessions WHERE ...;
COMMIT;
-- → Nessie 产生 1 个 commit 涉及 3 张表
```

读者要么看到全部改动，要么全看不到。**严格边界**：
- ✅ 通过 Nessie Catalog 写入（Spark/Flink 用 Nessie catalog、nessie-cli、Iceberg Nessie client）属于事务
- ❌ 绕过 Nessie 直接写 S3（`save("s3://...")` 或用非 Nessie catalog）**不参与** Nessie commit
- ❌ 多引擎混用（Trino 用 Nessie、Spark 用 Hive 同时写同表），Nessie 只看到 Trino 那半

生产铁律：**所有写入必须走 Nessie Catalog**，否则跨表原子性消失、提交图与实际存储状态脱节。

#### 4.3 Iceberg 单表 branch vs Nessie 跨表 commit

[`lakehouse-wiki__nessie.md` §3]：

| 维度 | Iceberg branch | Nessie 跨表 commit |
|---|---|---|
| 粒度 | 单表内 snapshot 祖先树 | Catalog 层 Merkle 提交图 |
| 典型场景 | 单表 WAP、单表历史分支 | 长期 ETL 分支、跨表 WAP |
| 合并语义 | fast-forward 指针移动 | merge / cherry-pick（含冲突裁决） |
| 跨表原子 | 不支持（单表 OCC） | 原生支持 |
| 实现复杂度 | spec 层，所有 Iceberg 实现都支持 | 需部署 Nessie Server |
| 读端语义 | 按 branch / snapshot-id 切换视图 | 按 branch / commit-id 切换视图 |

选型建议：**长期分支 + 跨表一致性累积**选 Nessie；**单次应用级原子多表**（如下单扣库存 + 写订单）用 Iceberg REST multi-table commit 更轻量。

#### 4.4 GC 与 expire_snapshots 的协同陷阱

[`lakehouse-wiki__nessie.md` §Mechanism 4] 这是 Nessie 生产事故的**头号来源**：

```
失败模式：Nessie GC 与 Iceberg expire_snapshots 各自独立跑
  Iceberg expire_snapshots 清掉 snapshot X
  → 但 snapshot X 被 Nessie branch / tag 引用
  → Nessie 查询报 "snapshot not found"，写入中断

正确做法：让 Nessie GC 成为唯一清理者
  1. nessie-gc mark：遍历所有 named reference，收集 live-contents-set
  2. nessie-gc sweep：清理 live-set 之外的文件
  3. 不再独立运行 Iceberg expire_snapshots
     （GC 已实现 snapshot 过期语义）
```

根因：Nessie 的 reference 视角与 Iceberg 的 snapshot 视角不一致。Iceberg `expire_snapshots` 只看本表 snapshot 的年龄与数量；Nessie GC 看 Catalog 全局 reference。在 Nessie 栈下必须让 Nessie GC 独占清理路径。

### 5. 工作流对比与决策

| 工作流 | Iceberg 单表 branch | Iceberg tag | Nessie branch | Nessie tag |
|---|---|---|---|---|
| 单表 WAP | ✅ | ❌（tag 不可写） | ✅ | ❌ |
| 跨表 WAP | ❌ | ❌ | ✅ | ❌ |
| 历史审计 | ✅（time-travel） | ✅（推荐） | ✅ | ✅ |
| A/B 实验数据 | ✅ | ❌ | ✅（更适合） | ❌ |
| 回归测试（用上周语料） | ✅（VERSION AS OF） | ✅（推荐） | ✅ | ✅ |
| 发布版本锁定 | ❌ | ✅ | ❌ | ✅ |
| 长期分支（数周-数月） | ⚠️（metadata 膨胀） | ✅ | ✅ | ✅ |

#### 5.1 RAG 评估：用上周语料回答今天的问题

一个典型的 RAG 回归测试工作流（结合 Module 16 / 17）：

```python
# 1. 在 LanceDB / Iceberg+Puffin 中，每个 release 打 tag
ALTER TABLE rag_corpus CREATE TAG `release-2026-06-15` AS OF VERSION 12345;

# 2. 评估时按 tag 加载历史语料
spark.conf.set("spark.sql.catalog.iceberg.tag", "release-2026-06-15")
corpus_df = spark.table("iceberg.rag_corpus")  # 看到 6-15 时的语料

# 3. 用历史语料 + 当前查询问题跑 retrieval
rag_eval = RagEvaluator(corpus=corpus_df, queries=today_queries)
results = rag_eval.run()
# 4. 对比今天 main 上的 retrieval 结果
today_results = rag_eval.run_on_current()

# 5. 对比 metrics：recall@k、nDCG、answer faithfulness
diff = compare(results, today_results)
```

tag 的不可变性保证：6-15 时的语料永远可复现，即使 main 上已更新了 100 次。这是论文级可复现实验的标准做法。

#### 5.2 dev / test / prod 隔离

Nessie 的典型分支拓扑：

```
main           ← prod，只通过 PR 合入
├── test       ← 集成测试，每周从 main rebase
│   ├── feature/A
│   └── feature/B
└── dev        ← 个人开发，临时
    ├── alice/exp-1
    └── bob/exp-2
```

每条分支是 Catalog 层的独立视图，写入落到独立 data file，main 不受污染。合并走 `MERGE BRANCH feature/A INTO test`。冲突时 Nessie 默认拒绝合并，由业务定义规则（force / cherry-pick / 人工 diff）。

### 6. 与 expire_snapshots / 维护的协同

Branch / tag 大幅改写了 `expire_snapshots` 的行为 [`iceberg-spec §Snapshot Expiration`]：

1. 收集每个 branch / tag 引用的 snapshot → retained set
2. 对每个 branch，沿 `parent_id` 回溯祖先，加入 retained set，直到：
   - 已到 lineage 根
   - snapshot 已超过 `max-snapshot-age-ms`
   - 已保留 `min-snapshots-to-keep` 个
3. 不在 retained set 的 snapshot 被删除（其 data file / manifest 由 orphan cleanup 兜底）

关键陷阱：
- **tag 永不过期但 tag 指向的 snapshot 可能被 branch 的 expire 删掉** → spec 通过 step 1 把 tag 引用的 snapshot 加入 retained set 防止这点
- **branch 数量爆炸** → `max-ref-age-ms` 是兜底，过期 ref 自动删除；不设上限则 metadata.json 的 refs map 无界增长
- **跨 branch 共享 data file** → expire 不能简单按"该 branch 不再引用"删 data file，必须看全表所有 ref；这也是为什么 `expire_snapshots` 是表级 procedure 而非 branch 级

## 陷阱与边界

- **TIMESTAMP AS OF 的歧义**：`current-snapshot-id` 可被人为指向任意 snapshot，timestamp → snapshot 映射可能命中非 main branch 的 snapshot；审计场景必须用 `VERSION AS OF <snapshot-id>`
- **branch 不是 git branch**：Iceberg branch 不支持差异合并，只有 fast-forward；两个 branch 同时写同表 main 时 OCC 频繁冲突，应用 partition 隔离或迁去 Paimon changelog 模式
- **schema 跨 branch 不一致**：branch 写入用表最新 schema，读取用 HEAD schema——这条规则会让"在老 branch 上写新列"成功，但读老 branch 看不到新列；E TL 失败常见根因
- **branch 长期不合并**：与 main 偏离越远，metadata.json 中的 snapshot 历史越深，scan planning 越慢；建议 branch max-ref-age-ms 不超过 30 天
- **tag 用作长期保留**：tag 永久保留 snapshot，但 data file 仍可能被独立 `remove_orphan_files` 误删——必须在 `remove_orphan_files` 前 `--dry-run` 确认
- **Nessie + Iceberg expire 同时跑**：Nessie 栈头号事故，必须让 Nessie GC 独占清理
- **跨表原子性边界**：只对"走 Nessie Catalog 的写入"生效；绕过 Nessie 直写 S3 不参与事务，且会让提交图与存储状态脱节
- **RocksDB Version Store 生产事故**：单点故障，生产必须用 Postgres + Multi-AZ 或 DynamoDB
- **row lineage 与 branch 协同的边界**（v3）：spec §542 明确"data file 在多 branch 间共享时，writer 可能复用另一 branch 的 `first_row_id`，也可能重新分配"——这意味着跨 branch 的 row_id 在某些实现下并非绝对唯一，做 RAG 评估追溯时要依赖 `(snapshot-id, first-row-id)` 组合而非裸 row_id
- **fast_forward 后的 dangling branch**：合并后未删除的旧 branch 持续累积 snapshot，metadata.json 膨胀；合并后立即 `DROP BRANCH`
- **MERGE 语义**：Nessie `MERGE` 在冲突时默认拒绝；不定义冲突策略的团队会卡在无数次 merge 失败上

## 参考文献

- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__spec-source.md` §Snapshot References §Snapshot Expiration §Snapshots §Row Lineage §Assignment of Snapshot IDs [iceberg-spec]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__branching.html` §Overview §Use Cases §Historical Tags §Audit Branch §Schema selection with branches and tags [iceberg-branching-docs]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__iceberg.md` §Code Examples §Branch / Tag (v2+ Data Git-like) §Snapshot Ancestry [wiki-iceberg]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__nessie.md` §Architecture §Mechanism 1-5 §Reality check [wiki-nessie]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/nessie/projectnessie__spec.html` [nessie-spec]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/diagrams/iceberg-v3-structure-doc.md` §3 Snapshot §15 Row Lineage Invariants [iceberg-v3-doc]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__maintenance.html` §expire_snapshots §Snapshot Retention [iceberg-maintenance-docs]

<div style="page-break-after: always;"></div>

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

<div style="page-break-after: always;"></div>

# Module 20 · 选型决策框架与团队演进

> Part VIII · 生产化与选型 · 第 2 模块
> 与上下游契约：上承 M19（生产化要点：维护 / 性能 / 可靠 / 安全），下接 M21（综合 case 与未来展望）。本模块回答"在我团队规模、业务场景、技术债现状下，应该选哪条 AI 数据湖路径"。

## 开篇 Why（约 380 字）

前 19 个模块已经把"8 层架构 + 两条主线 + 三范式"讲透。但落到一家公司、一个团队，决策不是"哪个技术最好"，而是"在我现在的成熟度、规模、业务主线上，哪条路径走得通"。三个常见错误：

1. **过早一体化**：团队只有 5 个人、向量规模百万级，却上 Lance + LanceDB + Iceberg + UC + Flink 全家桶——半年运维崩溃。
2. **过度保守**：BI 主线 + AI 已成核心业务，还在用 Hive + 离线 embedding 同步——RAG 落后竞品 6 个月。
3. **选错过渡路径**：选了 Polaris 但又想要 column-level mask，发现 Polaris 不做——治理层重做。

本模块给出**决策矩阵 + L1/L2/L3 成熟度模型 + 短期稳态→长期目标过渡路径**三件套，并用一张表对比主流厂商打包方案（Databricks / Snowflake / AWS / 阿里 / 腾讯），让架构师在 1 小时内画出自己的演进路线图。

## 主体 How

### 1. 决策矩阵：场景 × 规模 × 团队成熟度

决策三维度，先看场景主线（决定表格式族），再看规模（决定索引方案），最后看成熟度（决定 Catalog 与引擎组合）。

#### 1.1 场景维度

| 场景主线 | 特征 | 主表格式 | 索引主战 | 引擎主战 |
|---|---|---|---|---|
| **BI 主线** | 报表为主、SQL 为主、ACD 需求强 | Iceberg v3 | Parquet stats + Bloom | Spark + Trino |
| **流式主线** | CDC + 实时性 + upsert 频繁 | Paimon / Iceberg v3（DV） | Sequence Group + changelog | Flink + Spark |
| **多模主线** | 图像 / 文本 / 视频 + 训练 + RAG | Lance（主） + Iceberg（事实表） | HNSW / IVF-PQ + Lance Index | LanceDB + Spark + Ray |
| **RAG 主线** | 文本向量为王 + 高 QPS 检索 | Iceberg（事实） + Milvus / Lance（向量） | HNSW / DiskANN | Milvus + Trino + LangChain |

四类场景不是互斥——一家公司可能 BI + RAG 双主线、或多模 + 流式双主线。但**总有一条主线决定主表格式选型**，其余作为兼容。

#### 1.2 规模维度

规模决定索引方案与 Catalog 选型（小规模可以"够用就行"，大规模必须考虑治理平面与联邦）。

| 规模 | 数据量 | 向量数 | 推荐 |
|---|---|---|---|
| **百万级** | <10TB | <1M vectors | 单表格式 + 文件 stats，不需要独立向量 DB |
| **千万级** | 10-100TB | 1-10M vectors | Iceberg + Puffin Bloom / Lance 单机 |
| **亿级** | 100TB-1PB | 10-100M vectors | Iceberg + 独立向量 DB（Milvus / LanceDB 分布式） |
| **十亿级** | 1-10PB | 100M-1B vectors | Lance 分布式 + Catalog 治理平面（UC / Polaris） |
| **百亿向量级** | >10PB | >1B vectors | Lance + 多模 Catalog + 联邦（Gravitino 中间层） |

#### 1.3 团队成熟度维度（L1 / L2 / L3）

这是本模块的核心模型，借鉴 Dreyfus 模型思路，把数据团队成熟度分三级：

| 等级 | 团队规模 | 能力 | 典型栈 |
|---|---|---|---|
| **L1** | 1-3 平台 + 5-10 数据 | 单引擎 + 单表格式 | Spark + Iceberg + HMS（或 Glue） |
| **L2** | 3-10 平台 + 10-30 数据 + 3-5 ML | 多引擎 + 单 Catalog | Spark + Flink + Trino + Iceberg + Unity/Polaris |
| **L3** | 10+ 平台 + 30+ 数据 + 5+ ML + 治理 | BI + AI 融合 | Iceberg + Lance + 统一 Catalog + 多模检索 |

### 2. L1 / L2 / L3 成熟度模型详解

```mermaid
graph TD
  L1[L1 · 单引擎单格式<br/>Spark + Iceberg + HMS]
  L2[L2 · 多引擎单 Catalog<br/>+ Flink + Trino + UC/Polaris]
  L3[L3 · BI+AI 融合<br/>+ Lance + 多模检索 + 治理平面]
  L1 -->|扩引擎 + 加 Catalog| L2
  L2 -->|加多模 + 治理一体化| L3
  style L1 fill:#e8f5e9
  style L2 fill:#fff3e0
  style L3 fill:#fce4ec
```

#### 2.1 L1：单引擎 + 单表格式

**适用**：初创、中型业务、BI 为主。**核心目标**：把数据从 Hive / 裸 S3 上搬到 Iceberg，享受 ACID + schema 演化 + time-travel。

- **引擎**：Spark 单引擎，批为主、流可选（Structured Streaming + Iceberg sink）；
- **表格式**：Iceberg v2 起步，1.10+ 可上 v3；
- **Catalog**：HMS（兼容存量）或 Glue（AWS 纯栈）；
- **索引**：默认 Parquet stats + Iceberg partition pruning，不另建；
- **不要做**：上 Flink（多引擎复杂度）、上 Lance（多格式复杂度）、上独立向量 DB（治理负担）。

**L1 的成败关键**：maintenance 是否到位（M19 的四件套必须跑）。

#### 2.2 L2：多引擎 + 单 Catalog

**适用**：业务上 BI + 流式同时存在、数据团队 >10 人、需要数据治理。**核心目标**：从"单 Spark"扩到"Spark + Flink + Trino"，并引入治理平面。

- **引擎**：Spark（批 + ML）+ Flink（流）+ Trino（OLAP / BI）；
- **表格式**：Iceberg v3 + Paimon（流式 upsert 高频表可选）；
- **Catalog**：Unity Catalog OSS 或 Polaris——**这一步是 L1→L2 的关键跃迁**；
- **索引**：在 Iceberg 上加 Puffin Bloom（高基数列）、在 Paimon 上用 Secondary Index；
- **向量**：小规模（<1 亿）放 Puffin blob 提案；大规模（>1 亿）上独立 Milvus + Catalog 注册。

**L2 的关键决策**：Catalog 选 UC 还是 Polaris？

| 维度 | UC OSS | Polaris |
|---|---|---|
| 多模资产 | 部分（商业版全） | 不做 |
| 协议纯净度 | 自有 + REST | 纯 REST |
| RBAC | 基本 | 完整三层 |
| Credential Vending | 部分 | 强 |
| 适合 | 短期想走向 L3 | 想要纯 Iceberg、自加治理 |

[lakehouse-wiki__catalog-strategy] 的官方建议是：多模主需求 → UC；纯 Iceberg → Polaris；Git-like → Nessie；多 Catalog 联邦 → Gravitino。

#### 2.3 L3：BI + AI 融合

**适用**：业务上有 RAG / 多模检索需求、AI 已成产品核心、团队有专职 ML 平台。**核心目标**：BI 与 AI 共享一套 Catalog + 治理，避免双写双轨。

- **表格式**：Iceberg（事实表）+ Lance（多模 / 向量）；
- **Catalog**：Unity Catalog（OSS 或商业），把 Iceberg 表、Lance 表、向量 collection、Model 都纳入；
- **引擎**：Spark / Flink / Trino（BI 侧）+ LanceDB / Ray（AI 侧）+ LangChain / DSPy（RAG 层）；
- **检索**：Hybrid Search（dense + sparse）+ Rerank；
- **治理**：UC 内置 RBAC + 列级 mask + 审计；MLflow 注册模型、UC 注册数据集 → 训练-推理全链路 lineage。

L3 不是技术堆栈，是组织能力——需要 BI 团队与 AI 团队**共享 Catalog、共享权限模型、共享 lineage 视图**。

### 3. 短期稳态 → 长期目标过渡路径

这是来自 lake-plus-vector wiki 的**团队主张**[lakehouse-wiki__lake-plus-vector]——专门针对"BI + AI 共存 + 多模主线"的中大型团队。

```mermaid
graph LR
  Short[短期稳态 L1-L2<br/>范式 C: Iceberg + 独立向量 DB<br/>+ 统一 Catalog]
  Long[长期目标 L2-L3<br/>范式 B: Lance 多模主向量]
  Short -->|治理先统一 物理后整合| Long
  style Short fill:#e3f2fd
  style Long fill:#fce4ec
```

**三范式回顾**[lakehouse-wiki__lake-plus-vector]：

| 范式 | 物理栈 | 优势 | 代价 |
|---|---|---|---|
| **A** Puffin 向量下沉 | Iceberg + Puffin vector blob | 表与索引共演化 | Puffin vector blob 仍是社区提案 |
| **B** Lance 多模原生 | Lance（File+Table+Index） | 为多模 + 随机访问设计 | 生态新于 Parquet |
| **C** 独立向量 DB + 统一 Catalog | Iceberg + Milvus/Qdrant + UC/Polaris | 复用成熟向量 DB | 两套存储 + Catalog 仅"对齐" |

**为什么短期 C → 长期 B**[lakehouse-wiki__lake-plus-vector]：

1. **短期 C 的吸引力**：现有 Milvus / Qdrant 已在生产跑、QPS 稳定；Iceberg 事实表不动；只需要加一层统一 Catalog 把两边管起来。**ROI 最高、风险最低**。
2. **长期 B 的必要性**：随多模数据规模到亿-十亿向量级、训练任务频繁读 Lance Fragments、AI 与 BI 频繁 join，C 范式的"两套存储 + ETL 同步"成本累积超过 Lance 重构成本。
3. **过渡路径**："治理先统一、物理后整合"——先把 Catalog 切到 UC、把权限模型对齐、把 lineage 跑通；物理迁移分表分批做，不强求一次到位。

**这个推荐是主张，不是普适**[lakehouse-wiki__lake-plus-vector]：
> "纯 BI / 纯 LLM / 纯 Classical ML 团队不需要遵循这个推荐。"

如果你只有 BI 主线 → 走 L1 → L2，永远不需要 C→B。如果你是纯 LLM 公司、向量是核心 → 直接 L3 + Lance（B 范式），不需要经过 C。

### 4. 主流厂商"打包方案"对比

2024-2026 厂商都在做"AI 数据湖全家桶"，差异化在主表格式、Catalog、引擎绑定程度上。

| 厂商 | 主表格式 | Catalog | 引擎 | AI 能力 | 锁定程度 |
|---|---|---|---|---|---|
| **Databricks** | Delta（主写） + Iceberg（Uniform 读） | Unity Catalog（商业最强） | Photon + Spark + Databricks SQL | MLflow + AI Gateway + Lakebase（HTAP） | 高（商业栈深度） |
| **Snowflake** | Iceberg（托管） + Iceberg REST | Polaris（捐 Apache） + Snowflake Open Catalog | Snowflake 引擎 | Cortex + 模型仓库 | 中高 |
| **AWS** | Iceberg（S3 Tables 原生） | Glue + Polaris 可选 | Athena / EMR / Redshift | Bedrock（独立） | 中（S3 + Iceberg 开放） |
| **阿里 MaxCompute** | Iceberg + DataHub | DataWorks + DLF | MaxCompute + Hologres + Flink | PAI + 通义 | 中高 |
| **腾讯 Cloud Data Lake** | Iceberg + CosN | DLC + 元数据 | DLC + CIS + Doris | TI + OEM 向量 DB | 中高 |

**横向观察**：
- **Databricks**：方案最完整、AI 能力最深，但锁定最强——Delta 主写、Iceberg 通过 Uniform 暴露给外部，物理上仍是 Delta。Unity Catalog 商业版治理能力远超 OSS。
- **Snowflake**：策略是"开放 Catalog、商业引擎"——把 Polaris 捐给 Apache 占住协议层，引擎商业。Polaris 1.3 GA 已支持非 Iceberg 表 metadata（Generic Table），向"多格式 Catalog"扩展。
- **AWS**：S3 Tables（2024-12 GA）把 Iceberg 做成 S3 原生资源，内置 compaction + snapshot GC [aws-s3-tables-blog]——这是"对象存储即表格式"的范式转变。Bedrock 独立于数据湖。
- **阿里 / 腾讯**：本土化优势、合规模型完整；表格式都跟 Iceberg 主线，AI 能力依赖自家模型（通义 / 元宝）。

**选型启示**：
- 不愿深度锁定 → AWS（S3 Tables + Polaris + 多引擎）；
- 想要"最完整 AI 治理" → Databricks；
- 想要"纯净 Iceberg + 中立 Catalog" → Snowflake Open Catalog + 自选引擎；
- 中国合规场景 → 阿里 / 腾讯全家桶。

### 5. 一张图决策流程

```mermaid
flowchart TD
  Q1{主线是什么?}
  Q1 -->|BI| BI[Iceberg + Spark/Trino<br/>L1 起步]
  Q1 -->|流式| FL[Iceberg v3 DV 或 Paimon<br/>Flink + Spark]
  Q1 -->|多模/RAG| MM[Lance + Iceberg<br/>LanceDB + Trino]
  Q1 -->|混合| MX[先选主线 次要兼容]

  BI --> Q2{团队规模}
  FL --> Q2
  MM --> Q2
  MX --> Q2

  Q2 -->|L1 小团队| L1[L1: 单引擎 + HMS/Glue]
  Q2 -->|L2 中型| L2[L2: + Flink/Trino + UC/Polaris]
  Q2 -->|L3 大型 + AI 主线| L3[L3: + Lance + 统一治理]

  L1 --> Q3{是否需要向量?}
  L2 --> Q3
  L3 -->|默认 B 范式| C[path C→B]
  Q3 -->|否| No[不上向量 DB]
  Q3 -->|小规模| A[path A: Puffin blob]
  Q3 -->|大规模| C[path C: 独立 Milvus + Catalog]

  style BI fill:#e8f5e9
  style MM fill:#fce4ec
  style L3 fill:#fff3e0
```

## 陷阱与边界（约 450 字）

1. **不要直接抄大厂**——Netflix 用 Iceberg 跑 PB 没问题不代表你能跑，Netflix 有专职 Iceberg committer 团队（Ryan Blue 系）。L1 团队抄 L3 架构必死。

2. **范式 C 不是"过渡"是"稳态可终态"**——很多团队停在 C 不用上 B 完全 OK，C → B 只在"多模数据 + AI 训练 + BI 频繁 join"三者同时成立时才有 ROI。

3. **Catalog 升级是单向门**——HMS → UC / Polaris 迁移至少 6 个月（权限映射 + 血缘补充 + audit 接入）[lakehouse-wiki__catalog-strategy]。**千万不要"一次性迁移全部"**——按"新表走新 Catalog、旧表保留 HMS、逐步迁移"三阶段走。

4. **Unity Catalog OSS vs 商业能力差距巨大**[lakehouse-wiki__unity-catalog]——OSS 主要是核心 Catalog API + 基本 RBAC，"多模资产、列级 lineage、AI 治理"这些是商业版能力。不要看了 Databricks 营销就以为 OSS 能干所有事。

5. **L2 阶段不要过早引入 Lance**——Lance 适合"多模 + 随机访问 + 训练"场景。L2 团队如果只是 BI + 流式，引入 Lance 等于多养一个表格式生态，运维成本超过收益。

6. **Databricks Uniform 不是"真正开放 Iceberg"**——Delta 主写、Iceberg 通过 Uniform 同步读，物理仍是 Delta。**读端开放、写端锁定**。如果要"真正写也是 Iceberg"，得换 Tabular（已被 Databricks 收购，2024-06 后并入）或 Snowflake Open Catalog。

7. **决策矩阵是起点不是终点**——任何矩阵都简化了维度，真实选型还要看：现有数据债（HMS 存量多少）、合规要求（数据主权）、人才储备（会 Flink 的人几个）、预算（Databricks 商业版不便宜）。

8. **L3 不一定要 Lance**——如果 RAG 用文本向量为主、QPS 不极端、多模数据少，L3 完全可以"Iceberg + Milvus + UC"形态存在（C 范式稳态）。Lance 是为多模与随机访问原生优化，不是 L3 的硬门槛。

## 参考文献

本地来源（路径相对于 `datalake_materials/`）：

- `wikis/lakehouse-wiki__lake-plus-vector.md` — 三范式（A/B/C）、决策矩阵、团队主张（短期 C → 长期 B）[lakehouse-wiki__lake-plus-vector]
- `wikis/lakehouse-wiki__catalog-strategy.md` — Catalog 选型决策树、治理平面三阶段、HMS 迁移路径 [lakehouse-wiki__catalog-strategy]
- `wikis/lakehouse-wiki__catalog-landscape.md` — Catalog 横比矩阵（HMS/REST/Nessie/UC/Polaris/Gravitino）[lakehouse-wiki__catalog-landscape]
- `wikis/lakehouse-wiki__iceberg.md` — Iceberg 综述、Netflix 数据点、维护命令 SQL [lakehouse-wiki__iceberg]
- `wikis/lakehouse-wiki__unity-catalog.md` — UC OSS vs 商业能力差距、grant 示例 [lakehouse-wiki__unity-catalog]
- `wikis/lakehouse-wiki__polaris.md` — Polaris 三层 RBAC、Credential Vending、TLP 时间线 [lakehouse-wiki__polaris]
- `blogs/aws/aws__s3-tables-launch.html` — S3 Tables 原生 Iceberg 托管 [aws-s3-tables-blog]
- `blogs/snowflake/snowflake__introducing-polaris-catalog.html` — Polaris 来源背景（参考 INDEX）
- `blogs/databricks/databricks__iceberg-v3-ecosystem-unification.html` — Iceberg v3 生态统一 [databricks-iceberg-v3-blog]
- `blogs/others/lancedb__from-bi-to-ai-lance-and-iceberg.html` — Lance + Iceberg 协同 [lancedb-bi-to-ai-blog]

<div style="page-break-after: always;"></div>

# Module 21 · 综合案例与未来展望

> Part VIII · 生产化与选型 · 第 3 模块（终章）
> 与上下游契约：上承 M19（生产化）与 M20（决策矩阵 + L1/L2/L3）。本模块用一周路径串起整个课程，回顾 8 层架构、两条主线、三范式，并展望未来 3-5 年趋势。

## 开篇 Why（约 350 字）

21 个模块走完，理论够了；但架构师真正动手时面对的是"从 0 到 1 搭一个 AI 数据湖"——下周交付 demo，下个季度生产化。本模块给出**一周路径**，每天一个具体动作（含关键命令 / SQL / 配置），让你从空 S3 bucket 走到能跑 RAG + BI + 流式更新的最小可生产系统。

随后用四家工业案例（Netflix / Uber / Pinterest / Airbnb）验证路径的现实性——他们的湖仓实践要点都印证了课程里的某个决策点。最后展望四个未来趋势：Composable Data Stack、多模原生、Catalog 标准化、Iceberg v3+ 与 AI 工作负载原生化。

本模块是终章，也是起点——读完它你应当能写出自家 ADR（Architecture Decision Record）。

## 主体 How

### 1. 综合案例：从 0 搭一个 AI 数据湖（一周路径）

**前提假设**（中大型团队、BI + AI 双主线、L2 起步）：
- AWS 账号（S3 + Glue 可用）；
- 团队会 Spark + 一点 Flink；
- 业务：电商日志 + 商品图片 + 客服对话，要做 BI 报表 + 商品搜索 RAG。

```mermaid
gantt
  title 一周路径
  dateFormat YYYY-MM-DD
  axisFormat %m-%d
  section Day1 基础栈
  选 S3+Iceberg+Lance+UC           :d1, 2026-07-01, 1d
  section Day2 数据入湖
  CDC + 批量回填                    :d2, 2026-07-02, 1d
  section Day3 BI
  Trino on Iceberg                  :d3, 2026-07-03, 1d
  section Day4 向量入湖
  Lance + CLIP embedding            :d4, 2026-07-04, 1d
  section Day5 RAG
  Hybrid Search + Rerank            :d5, 2026-07-05, 1d
  section Day6 流式
  Flink + Paimon → Iceberg          :d6, 2026-07-06, 1d
  section Day7 生产化
  Maintenance + Monitoring          :d7, 2026-07-07, 1d
```

#### Day 1 · 选基础栈

**目标**：S3 + Iceberg + Lance + Unity Catalog 基础设施就位。

```bash
# 1. 创建 S3 bucket（启用 versioning + server-side encryption）
aws s3api create-bucket --bucket my-datalake-2026 --region us-east-1
aws s3api put-bucket-versioning \
  --bucket my-datalake-2026 \
  --versioning-configuration Status=Enabled

# 2. 启动 Unity Catalog OSS（docker-compose）
git clone https://github.com/unitycatalog/unitycatalog
cd unitycatalog && docker compose up -d

# 3. 创建 catalog + schema（UC CLI）
bin/uc table create-catalog --name prod
bin/uc table create-schema --catalog prod --name sales
bin/uc table create-schema --catalog prod --name images
```

**Iceberg 表创建**（Spark 4.0 + Iceberg 1.10）：

```sql
-- Spark SQL
CREATE TABLE prod.sales.events (
  event_id    BIGINT,
  user_id     BIGINT,
  event_type  STRING,
  amount      DECIMAL(20,2),
  ts          TIMESTAMP
) USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES (
  'format-version' = '3',
  'write.target-file-size-bytes' = '536870912',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '20',
  'commit.retry.num-retries' = '8',
  'history.expire.max-snapshot-age-ms' = '604800000'  -- 7 days
);
```

**Lance 数据集创建**（Python）：

```python
import lance
import pyarrow as pa

schema = pa.schema([
    ('image_id', pa.int64()),
    ('product_id', pa.int64()),
    ('image_uri', pa.string()),
    ('embedding', pa.list_(pa.float32(), 512)),  # CLIP dim
])
lance.write_dataset(
    pa.table({"image_id": [], "product_id": [], "image_uri": [], "embedding": []},
             schema=schema),
    "s3://my-datalake-2026/lance/images",
    mode="create"
)
```

#### Day 2 · 数据入湖（CDC + 批量回填）

**MySQL CDC → Iceberg**（Flink SQL）：

```sql
-- Flink SQL, 用 Flink CDC connector
CREATE TABLE mysql_events_src (
  event_id BIGINT,
  user_id BIGINT,
  event_type STRING,
  amount DECIMAL(20,2),
  ts TIMESTAMP(3),
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'mysql.prod',
  'database-name' = 'sales',
  'table-name' = 'events'
);

CREATE TABLE iceberg_events_sink (
  PRIMARY KEY (event_id) NOT ENFORCED
) PARTITIONED BY (days(ts)) WITH (
  'connector' = 'iceberg',
  'catalog-name' = 'unity',
  'catalog-impl' = 'rest',
  'uri' = 'http://unity:8080',
  'warehouse' = 's3://my-datalake-2026/warehouse',
  'format-version' = '3',
  'write.upsert.enabled' = 'true'
) LIKE prod.sales.events;

INSERT INTO iceberg_events_sink
SELECT * FROM mysql_events_src;
```

**批量回填历史数据**（Spark）：

```python
# 读历史 Parquet（来自老 Hive 表）→ 写入 Iceberg
df = spark.read.parquet("s3://old-hive/events_history/")
df.writeTo("prod.sales.events").append()
```

回填完后立刻跑一次 `rewrite_data_files` 把历史小文件合并（老 Hive 表文件普遍 100MB 以下）。

#### Day 3 · BI 接入（Trino on Iceberg）

```sql
-- Trino config: etc/catalog/unity.properties
# connector.name=iceberg
# iceberg.catalog.type=rest
# iceberg.rest-catalog.uri=http://unity:8080
# iceberg.rest-catalog.warehouse=s3://my-datalake-2026/warehouse
# iceberg.rest-catalog.security=oauth2
# iceberg.rest-catalog.oauth2.credential=...

-- 测试查询
SELECT event_type, count(*), sum(amount)
FROM prod.sales.events
WHERE ts >= DATE '2026-06-01'
GROUP BY event_type
ORDER BY count(*) DESC;
```

**性能调优**：Trino 配置 `iceberg.metadata-cache.enabled=true`、`iceberg.data-cache.enabled=true`，对热点分区表查询延迟可从 30s 降到 3s。

#### Day 4 · 向量入湖（Lance + CLIP embedding）

```python
import lance, torch
from transformers import CLIPModel, CLIPProcessor
from PIL import Image
import pyarrow as pa

# 加载 CLIP
model = CLIPModel.from_pretrained("openai/clip-vit-base-patch32")
processor = CLIPProcessor.from_pretrained("openai/clip-vit-base-patch32")

# 批量计算 embedding（伪代码，按 image_uri 读 S3）
def embed(image_uri):
    img = Image.open(s3.open(image_uri))
    inputs = processor(images=img, return_tensors="pt")
    with torch.no_grad():
        emb = model.get_image_features(**inputs)
    return emb[0].tolist()

# 写入 Lance 并创建 IVF-PQ 索引
records = [{"image_id": i, "product_id": p, "image_uri": u, "embedding": embed(u)}
           for i, p, u in image_list]

lance.write_dataset(pa.Table.from_pylist(records, schema=schema),
                    "s3://my-datalake-2026/lance/images",
                    mode="overwrite")

# 创建索引
import lance.vector
vec_dataset = lance.dataset("s3://my-datalake-2026/lance/images")
vec_dataset.create_index(
    "embedding",
    index_type="IVF_PQ",
    num_partitions=256,
    num_sub_vectors=16
)
```

#### Day 5 · RAG demo（Hybrid Search + Rerank）

```python
from lancedb import connect
from openai import OpenAI

db = connect("s3://my-datalake-2026/lance")
images = db.open_table("images")

# 用户查询
query = "红色连衣裙"
client = OpenAI()
query_emb = client.embeddings.create(
    input=query, model="text-embedding-3-small"
).data[0].embedding

# 1. ANN 向量检索 top 50
candidates = images.search(query_emb).limit(50).to_list()

# 2. 加上 SQL 过滤（混合检索）
from trino import dbapi
conn = dbapi.connect("trino", port=8080, user="rag")
cur = conn.cursor()
cur.execute(f"""
  SELECT product_id, name, category
  FROM prod.sales.products
  WHERE category IN ('dress', 'skirt') AND status = 'active'
""")
sql_results = {row[0]: row for row in cur.fetchall()}

# 3. Rerank（用 cross-encoder）
from sentence_transformers import CrossEncoder
reranker = CrossEncoder('cross-encoder/ms-marco-MiniLM-L-6-v2')
reranked = sorted(
    candidates,
    key=lambda c: reranker.predict([(query, c['image_uri'])])[0],
    reverse=True
)[:5]

# 4. 把 top-5 商品图 + 文本拼成 prompt 喂 LLM
# ...
```

这一步把"Iceberg 事实表（Trino 查）+ Lance 向量（LanceDB 查）+ LLM 推理"三件事在一个 RAG 流程里串起来，验证 BI + AI 融合架构可行。

#### Day 6 · 流式更新（Flink + Paimon → Iceberg）

Paimon 适合高频 upsert；Iceberg 适合 BI 查询。组合：Paimon 做"近实时层"、Iceberg 做"分析层"，Flink job 每小时把 Paimon 数据 compaction 后批量 append 到 Iceberg。

```sql
-- Flink SQL: Paimon 实时层
CREATE TABLE paimon_events (
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'connector' = 'paimon',
  'warehouse' = 's3://my-datalake-2026/paimon',
  'bucket' = '4',
  'changelog-producer' = 'input'
) LIKE mysql_events_src;

INSERT INTO paimon_events SELECT * FROM mysql_events_src;

-- 每小时 compaction + 同步到 Iceberg（用 Flink Iceberg sink）
INSERT INTO iceberg_events_sink
SELECT * FROM paimon_events /*+ OPTIONS('scan.mode'='incremental') */;
```

#### Day 7 · 生产化（maintenance + monitoring）

```sql
-- 每日 maintenance（Airflow DAG 调度）
CALL system.rewrite_data_files('prod.sales.events',
  options => map('target-file-size-bytes', '536870912'));

CALL system.expire_snapshots('prod.sales.events',
  TIMESTAMP '2026-06-30 00:00:00');

CALL system.rewrite_manifests('prod.sales.events');

-- 每周（older_than=7 days，绝不低于 3 天底线）
CALL system.remove_orphan_files(
  table => 'prod.sales.events',
  older_than => TIMESTAMP '2026-06-24 00:00:00'
);
```

**监控**（Prometheus + Grafana）：

| 指标 | 阈值 | 告警动作 |
|---|---|---|
| `iceberg_table_file_count` | 单分区 >1000 | 触发 rewrite_data_files |
| `iceberg_table_snapshot_count` | >1000 | 触发 expire_snapshots |
| `iceberg_table_metadata_size` | >10MB | 触发 metadata delete-after-commit |
| `flink_job_checkpoint_duration` | >5min | CDC 流式任务告警 |
| `trino_query_p99_latency` | >30s | 看 plan / scan 文件数 |
| `lance_index_recall@10` | <0.95 | 触发 index rebuild |

至此一周走完，demo 跑通、生产化任务上线、监控覆盖关键指标。

### 2. 工业案例：Netflix / Uber / Pinterest / Airbnb

> 注：以下要点来自课程已收录的本地资料；Netflix / Pinterest / Airbnb 官方博客因反爬未抓全，引用以 wiki 综述 + Iceberg 官方数据点为主。

#### 2.1 Netflix

[lakehouse-wiki__iceberg] 综述列出 Netflix 数据点：

- 公司 Iceberg 表 > 100K；
- 最大单表 PB 级、十亿级 data file 数；
- 从 Hive 时代 LIST 分钟级 plan，降到 Iceberg 秒级 plan；
- Iceberg 项目由 Netflix 工程师（Ryan Blue 等）发起，2018 捐 Apache。

**核心启示**：Netflix 用 Iceberg 解决了"Hive 在 S3 上 LIST 慢 + 并发 commit 不可靠"两个根本问题。**生态起源即 Netflix 自身痛点**——这就是为什么 S3 用户优先选 Iceberg。

#### 2.2 Uber

[blogs/uber]：Uber Hoodie 项目（2017）解决"增量处理 + upsert + 幂等"问题，后来捐给 Apache 成为 Hudi。Uber 的诉求是 trip 数据 CDC + 实时分析，Hudi 设计了 copy-on-write / merge-on-read 双模式 + record key 索引。

**核心启示**：Uber 是"流式 + upsert 高频"场景的代表。如果业务模式类似（订单 / 行程 / 支付），L2 阶段可以选 Hudi 或 Paimon 替代 Iceberg + DV。**Uber 没选 Iceberg 是因为 Iceberg v2 之前 row-level delete 还不成熟**——v3 时代这个差距缩小了。

#### 2.3 Pinterest

Pinterest 公开技术博客曾讨论 Iceberg 在广告 impression 数据上的应用（来源参考本课程收录的 lake-plus-vector wiki）。要点：

- 广告 impression 表 PB 级、按时间分区；
- 用 Iceberg 替换 Hive 后，下游 BI 查询从分钟级降到秒级；
- 维护调度（rewrite_data_files + expire_snapshots）每日跑，小文件控制好。

**核心启示**：BI 主线 + 大规模时序数据 → Iceberg + 强 maintenance 是经过工业验证的稳态。

#### 2.4 Airbnb

Airbnb 公开技术博客涉及数据治理与 ML 平台，落到 lakehouse 上要点：

- 用 Iceberg 做事实表 + Spark 做 ML 训练特征读取；
- Schema 演化频繁（产品迭代快），column ID 机制让演化零成本；
- Time-travel 让 ML 实验可复现（同一 snapshot 训练同一样本）。

**核心启示**：ML 团队的"可复现性 + schema 友好"诉求正好对应 Iceberg 的 column ID + snapshot 设计——这不是巧合，是 Netflix 当年设计 Iceberg 的目标之一。

### 3. 未来趋势

#### 3.1 Composable Data Stack

[meta-composable-manifesto-vldb-2023] 提出的"可组合数据管理"愿景：把数据库从单体拆成"语言前端 → IR → optimizer → execution → runtime"五层模块，每层独立选择、用 Apache Arrow / Substrait / Velox 等开放组件组装。

```
Language Frontend → IR (Substrait) → Optimizer → Execution (Velox/DataFusion) → Runtime
```

**对湖仓的影响**：
- Iceberg / Lance / Parquet 作为"存储原语"，被任何 composable 引擎直接读；
- Substrait IR 让"Spark 写的 SQL"和"Trino 写的 SQL"在物理执行层一致；
- 引擎厂商从"造全栈"转向"造某个组件"——用户组装。

#### 3.2 多模原生（Lance + 多模 DB 一体化）

[lakehouse-wiki__lake-plus-vector] B 范式方向：Lance 把 data + vector index + version 元数据统一在 Fragment 内，LanceDB 嵌入式直接读对象存储。**未来 3 年趋势**：

- Lance 格式 v2.2+ 引入 Blob V2 / 嵌套 schema 演化 / Map 类型原生支持（参考 [lancedb-bi-to-ai-blog] 综述）；
- 多模 DB（LanceDB / Milvus / pgvector）继续向"湖原生"演进——直接读 S3、不复制数据；
- Parquet + Lance 互操作：DuckDB Lance 扩展让 SQL 直接查 Lance。

#### 3.3 Catalog 标准化（Unity / Polaris / Gravitino 三足鼎立）

[lakehouse-wiki__catalog-strategy] 给出"治理平面三阶段"模型——2024-2026 是从"协议时代"到"治理平面时代"的转折：

```
字典时代(HMS)  →  协议时代(REST)  →  治理平面时代(UC/Polaris/Gravitino)
   2010s            2020-2023              2024-2026+
```

**未来 3 年格局**：
- **Unity Catalog**：商业能力最全，OSS 持续扩展，多模治理 de facto 标准；
- **Apache Polaris**：2026-02 TLP，纯净 Iceberg REST + RBAC，Snowflake 系生态锚点；
- **Apache Gravitino**：TLP，多元数据源联邦，多 HMS / 多 Catalog 统一中间层。

Catalog 之间的互操作靠 Iceberg REST 协议——"A Catalog 建的表 B Catalog 读"将越来越普遍。

#### 3.4 Iceberg v3+ 演进方向

[lakehouse-wiki__iceberg] 列出 v3 八大新特性（DV、Row Lineage、Variant、Geo、Nanosecond TS、Default Values、Multi-arg Transforms、Encryption Keys）。**v3 之后方向**：

- **Vector Index Spec**：Puffin blob 标准化 HNSW / IVF-PQ 类型，让"湖上向量检索"真正跨引擎（目前社区提案阶段）；
- **统计文件普及**：partition statistics（v3 引入字段）让大表 plan 进一步加速；
- **Generic Table**：Polaris 1.3 已支持非 Iceberg 表 metadata，Catalog 不再绑定单一表格式；
- **v4 提案**：spec 内部讨论（2026 仍在 draft），可能引入"branch as first-class object"等更深 branching 语义。

#### 3.5 AI 工作负载原生化

未来 3-5 年，AI 工作负载会从"在湖上跑"变成"为湖原生设计"：

- **Embedding cache**：Lance / Puffin 把 embedding 当表的一列存储，避免每次推理都调模型 API；
- **Retrieval trace**：每次 RAG 检索的"query → top-k → prompt → answer"全链路作为 Iceberg 表记录，可 time-travel 复现任何历史回答；
- **Agent state**：AI agent 的 memory / tool calls / observations 用 Iceberg 表存储，schema 演化支持 agent capability 扩展；
- **Training data versioning**：Lance Fragment + Iceberg snapshot 让 ML 团队"checkout snapshot_id 训练"成为标准操作，替代今天的 DVC / LakeFS。

这些能力会重新定义"数据湖"——从"BI 仓库"变成"BI + AI + Agent 共享的信任基础设施"。

### 4. 课程总结

8 层架构回顾（M1）：

```
1. 物理存储       — S3 / HDFS / 本地 FS（对象存储语义）
2. 文件格式       — Parquet / ORC / Avro / Arrow / Lance
3. 表格式         — Iceberg v3 / Lance / Delta / Hudi / Paimon
4. 索引与统计     — Puffin / Bloom / HNSW / IVF-PQ / DiskANN
5. Catalog 与治理 — UC / Polaris / Gravitino / Nessie / HMS
6. 计算与查询引擎 — Spark / Flink / Trino / DuckDB / LanceDB
7. AI/ML 负载     — 训练 / RAG / 多模检索 / Agent
8. 业务流         — CDC / BI / 流批统一 / time-travel
```

两条主线（M2）：
- **Iceberg 主线**（BI / SQL）：协议成熟、生态广、Netflix / Pinterest 工业验证；
- **Lance 主线**（ML / 向量 / 多模）：原生设计、生态年轻、字节跳动 Volcano Engine 等大厂采用。

三范式决策（M12）：
- **A**：Puffin 向量下沉（Iceberg 生态内）；
- **B**：Lance 多模原生（重写栈）；
- **C**：独立向量 DB + 统一 Catalog（短期稳态、最低风险）。

**团队主张**：BI+AI 共存的中大型团队走 C → B（治理先统一、物理后整合）。

## 陷阱与边界（约 400 字）

1. **一周路径是 demo 不是生产**——Day 7 的"生产化"只是把 maintenance 跑起来、监控接上，真正生产化还要：HA 部署（Unity/Polaris 至少 3 副本）、灾备演练、SLA 监控、cost 优化（S3 lifecycle + Intelligent-Tiering）。

2. **工业案例不可照搬**——Netflix 跑 PB 表有专职 committer 团队、Uber 用 Hudi 因为业务模式匹配。每家案例都是"在某个特定时间窗、某个特定业务规模"下的局部最优，时间维度（Hudi 起步时 Iceberg v2 还没出）和规模维度都不能直接抄。

3. **未来趋势不是承诺**——Composable Data Stack 宣言是 vision paper，落地需要 5-10 年；Vector Index Spec 仍是社区提案；v4 spec 还在 draft。架构师要做的是"押注趋势但保持可逆"——选 Iceberg 是因为它在大多数未来里都不会输。

4. **RAG demo 不等于生产 RAG**——Day 5 的 50 行 Python 跑通不代表能扛线上 QPS。生产 RAG 需要：embedding cache、查询路由、A/B 实验框架、retrieval 评估指标、prompt 版本管理、模型 fallback。湖提供"数据 + 检索"，RAG 平台是另一层工程。

5. **不要为未来过度设计**——看到"AI 工作负载原生化"就把表格式全切 Lance 是赌徒思维。**今天能用 Iceberg 解决的不要等明天**，明天真到了 Lance 成熟再迁移——Iceberg → Lance 物理迁移有工具，不会从零开始。

6. **Catalog 标准化是双刃剑**——三足鼎立意味着选错一边可能未来被边缘化。但 Iceberg REST 协议保证"今天写的表明天还能被任何 Catalog 读"——押注协议而不是押注实现。

## 参考文献

本地来源（路径相对于 `datalake_materials/`）：

- `papers/query-engines/meta__composable-data-management-manifesto-vldb-2023.pdf` — Composable Data Management Manifesto（Meta/Voltron/Databricks/Sundeck 联合 vision paper）[meta-composable-manifesto-vldb-2023]
- `wikis/lakehouse-wiki__home.md` — wiki 全景导航、学习路径、ADR 列表 [lakehouse-wiki__home]
- `wikis/lakehouse-wiki__iceberg.md` — Netflix 数据点、v3 八大特性、维护 SQL 全套 [lakehouse-wiki__iceberg]
- `wikis/lakehouse-wiki__lake-plus-vector.md` — 三范式 + 团队主张 C → B [lakehouse-wiki__lake-plus-vector]
- `wikis/lakehouse-wiki__catalog-strategy.md` — Catalog 治理平面三阶段、HMS 迁移路径 [lakehouse-wiki__catalog-strategy]
- `wikis/lakehouse-wiki__catalog-landscape.md` — Catalog 横比矩阵 [lakehouse-wiki__catalog-landscape]
- `blogs/uber/uber__hoodie-hudi-origin-apache-mirror.html` — Uber Hoodie（Hudi 前身）起源 [uber-hoodie-blog]
- `blogs/others/lancedb__from-bi-to-ai-lance-and-iceberg.html` — Lance + Iceberg 协同综述 [lancedb-bi-to-ai-blog]
- `blogs/aws/aws__s3-tables-launch.html` — S3 Tables 原生 Iceberg 托管 [aws-s3-tables-blog]
- `blogs/databricks/databricks__iceberg-v3-ecosystem-unification.html` — Iceberg v3 生态统一 [databricks-iceberg-v3-blog]
- `blogs/others/google__whats-new-in-iceberg-v3.html` — Iceberg v3 新特性（Google 视角）[google-iceberg-v3-blog]
- `course/00-outline.md` — 课程大纲（8 层架构 + 21 模块布局）[course-outline]

<div style="page-break-after: always;"></div>

# 附录 A · 术语表

| 术语 | 全称 | 一句话定义 |
|---|---|---|
| Iceberg | Apache Iceberg | BI/SQL 主线湖表协议，spec 而非系统 |
| Lance | Lance Format / LanceDB | ML/向量/多模主线湖表格式，random-access-first |
| Puffin | Iceberg Puffin File Format | Iceberg 的辅助索引/统计 blob 容器 |
| SBBF | Split Block Bloom Filter | 256-bit 块式 Bloom Filter，Parquet & Lance 共用算法 |
| DV | Deletion Vector | v3 的二进制行级删除载体（Roaring Bitmap） |
| OCC | Optimistic Concurrency Control | Iceberg 默认并发模型，CAS commit |
| CAS | Compare-And-Swap | Catalog 指针原子切换 |
| MoR | Merge-on-Read | 读取时合并删除文件 |
| CoW | Copy-on-Write | 写入时重写受影响 data file |
| WAP | Write-Audit-Publish | audit-branch 写 → 校验 → fast-forward 发布 |
| ANN | Approximate Nearest Neighbor | 向量近似最近邻检索 |
| HNSW | Hierarchical Navigable Small World | 分层图 ANN 算法 |
| IVF-PQ | Inverted File + Product Quantization | 倒排桶 + 乘积量化 |
| CDC | Change Data Capture | 数据库变更捕获 |
| Catalog | Lakehouse Catalog | 维护 table → metadata pointer 的服务 |
| REST Catalog | Iceberg REST Catalog 协议 | spec 化的 Catalog HTTP API |
| Fragment | Lance Fragment | Lance 表横向切片单元 |
| Row Lineage | v3 Row Lineage | 稳定 row_id 跨 snapshot 追溯 |

# 附录 B · 关键 spec 与文件位置速查

| Spec / 文档 | 本地路径 |
|---|---|
| Iceberg Table Spec | `specs/iceberg/apache-iceberg__spec-source.md` |
| Iceberg Puffin Spec | `specs/iceberg/apache-iceberg__puffin-spec-source.md` |
| Iceberg REST Catalog OpenAPI | `specs/iceberg/apache-iceberg__rest-catalog-openapi.yaml` |
| Iceberg View Spec | `specs/iceberg/apache-iceberg__view-spec-source.md` |
| Iceberg Branching Docs | `docs/iceberg/apache-iceberg__branching.html` |
| Iceberg Maintenance Docs | `docs/iceberg/apache-iceberg__maintenance.html` |
| Lance Format Overview | `specs/lance/lancedb__format-overview.html` |
| Lance File Format | `specs/lance/lancedb__format-file.html` |
| Lance Table Format | `specs/lance/lancedb__format-table.html` |
| Parquet Format README | `specs/parquet/apache-parquet__format-readme.md` |
| Parquet Bloom Filter | `specs/parquet/apache-parquet__bloom-filter.md` |
| Parquet Encodings | `specs/parquet/apache-parquet__encodings.md` |
| Parquet Page Index | `specs/parquet/apache-parquet__page-index.md` |
| Parquet Encryption | `specs/parquet/apache-parquet__encryption.md` |
| Delta Protocol | `specs/delta/delta-io__protocol.md` |
| Hudi Tech Specs 1.0 | `specs/hudi/apache-hudi__tech-specs-1point0.html` |
| Paimon Spec Overview | `specs/paimon/apache-paimon__spec-overview.html` |
| Nessie Spec | `specs/nessie/projectnessie__spec.html` |
| Polaris Spec | `specs/polaris/` |
| Unity Catalog Spec | `specs/unity-catalog/` |
| Iceberg v3 Structure Doc | `diagrams/iceberg-v3-structure-doc.md` |
| Iceberg v3 Structure Diagram | `diagrams/iceberg-v3-structure.html` |
| lakehouse-wiki Home | `wikis/lakehouse-wiki__home.md` |
| lakehouse-wiki Lake+Vector | `wikis/lakehouse-wiki__lake-plus-vector.md` |

# 附录 C · 各模块文件位置

| Module | 文件 |
|---|---|
| 大纲 | `course/00-outline.md` |
| M0 | `course/01-module-00-why-ai-datalake.md` |
| M1 | `course/02-module-01-8-layer-architecture.md` |
| M2 | `course/03-module-02-iceberg-vs-lance.md` |
| M3 | `course/04-module-03-object-storage.md` |
| M4 | `course/05-module-04-columnar-formats.md` |
| M5 | `course/06-module-05-lake-table-abstractions.md` |
| M6 | `course/07-module-06-iceberg-v3-deep-dive.md` |
| M7 | `course/08-module-07-lance-deep-dive.md` |
| M8 | `course/09-module-08-table-format-comparison.md` |
| M9 | `course/10-module-09-iceberg-index-stats.md` |
| M10 | `course/11-module-10-lance-index-vector-db.md` |
| M11 | `course/12-module-11-catalog-rest.md` |
| M12 | `course/13-module-12-lake-plus-vector.md` |
| M13 | `course/14-module-13-batch-stream-engines.md` |
| M14 | `course/15-module-14-olap-lakebase-htap.md` |
| M15 | `course/16-module-15-ml-training.md` |
| M16 | `course/17-module-16-rag-multimodal.md` |
| M17 | `course/18-module-17-five-business-flows.md` |
| M18 | `course/19-module-18-time-travel-branch.md` |
| M19 | `course/20-module-19-productionization.md` |
| M20 | `course/21-module-20-decision-maturity.md` |
| M21 | `course/22-module-21-case-future.md` |

# 附录 D · v3 八大新特性落点速查

| 新特性 | 落点 | 模块 |
|---|---|---|
| Binary Deletion Vectors | Puffin `deletion-vector-v1` blob，Roaring Bitmap 序列化 | M6 / M9 |
| Row Lineage | `next-row-id` 继承链贯穿 table/snapshot/manifest/data_file/row | M6 / M18 |
| Variant Type | 新数据类型，存半结构化 JSON | M6 |
| Geometry / Geography | GeoParquet 对齐的地理空间类型 | M6 |
| Nanosecond Timestamp(tz) | 新数据类型，纳秒精度时间戳 | M6 |
| Default Values | `initial-default` / `write-default`，不重写历史文件 | M6 |
| Multi-arg Partition Transforms | 如 `bucket(N, truncate(col))` 组合变换 | M6 |
| Table Encryption Keys | 表级 DEK 元数据，端到端加密铺路 | M6 / M19 |

