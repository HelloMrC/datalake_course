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
