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
