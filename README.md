# AI 数据湖生态架构课程

> 面向资深架构师的系统性课程 · 21 模块 · 约 8 万字
> 版本 v1.0 · 目标读者：资深架构师 / 数据平台负责人

从 **数据仓库 → 数据湖 → 湖仓一体 → AI 数据湖** 的四代演进出发，建立 **8 层生态架构**心智模型，深入两条主线表格式（**Iceberg v3** 与 **Lance**），并把架构映射到 CDC 入湖、BI 查询、流批统一、RAG、多模检索、ML 训练、time-travel 分支等真实业务流。

---

## 课程目标

学完本课程后，你应当能够：

1. **理解演进动机** —— 四代数据架构演进，以及 BI / AI 双栈架构的核心痛点。
2. **建立 8 层架构心智模型** —— 物理存储 → 文件格式 → 表格式 → 索引与统计 → Catalog 与治理 → 计算与查询引擎 → AI/ML 负载 → 业务流。
3. **掌握两条主线表格式**
   - **Iceberg v3**（BI / SQL 主线）：14 类元素全解 + v3 八大新特性。
   - **Lance**（ML / 向量 / 多模主线）：File + Table + Index 三层解耦。
4. **将架构映射到真实业务流** —— CDC 入湖、BI 查询、流批统一、RAG、多模检索、ML 训练、time-travel 分支开发。
5. **掌握生产化与选型决策** —— 维护、性能、可靠性、安全，及 L1–L3 成熟度演进路径。

---

## 模块大纲（8 部分 · 21 模块）

### Part I · 全景与动机
| 模块 | 主题 | 文件 |
|---|---|---|
| M0 | 为什么需要"AI 数据湖" | [01-module-00-why-ai-datalake.md](01-module-00-why-ai-datalake.md) |
| M1 | 数据湖生态全景：8 层架构模型 | [02-module-01-8-layer-architecture.md](02-module-01-8-layer-architecture.md) |
| M2 | 两条主线对比：Iceberg（BI/SQL）vs Lance（ML/Vector） | [03-module-02-iceberg-vs-lance.md](03-module-02-iceberg-vs-lance.md) |

### Part II · 基础层
| 模块 | 主题 | 文件 |
|---|---|---|
| M3 | 物理存储与对象存储语义 | [04-module-03-object-storage.md](04-module-03-object-storage.md) |
| M4 | 列式文件格式族（Parquet / ORC / Avro / Arrow） | [05-module-04-columnar-formats.md](05-module-04-columnar-formats.md) |

### Part III · 表格式层（核心模块）
| 模块 | 主题 | 文件 |
|---|---|---|
| M5 | 湖表格式核心抽象（Snapshot / Manifest / OCC） | [06-module-05-lake-table-abstractions.md](06-module-05-lake-table-abstractions.md) |
| M6 | Iceberg v3 深度剖析（14 类元素 + 八大新特性） | [07-module-06-iceberg-v3-deep-dive.md](07-module-06-iceberg-v3-deep-dive.md) |
| M7 | Lance 深度剖析（File + Table + Index 三层） | [08-module-07-lance-deep-dive.md](08-module-07-lance-deep-dive.md) |
| M8 | 横向对比与选型决策（Delta / Hudi / Paimon / Iceberg / Lance） | [09-module-08-table-format-comparison.md](09-module-08-table-format-comparison.md) |

### Part IV · 索引与统计层
| 模块 | 主题 | 文件 |
|---|---|---|
| M9 | Iceberg 索引与统计生态（Puffin / Statistics / Bloom Filter） | [10-module-09-iceberg-index-stats.md](10-module-09-iceberg-index-stats.md) |
| M10 | Lance 索引族与独立向量 DB（HNSW / IVF-PQ / DiskANN / Milvus / pgvector） | [11-module-10-lance-index-vector-db.md](11-module-10-lance-index-vector-db.md) |

### Part V · Catalog 与治理层
| 模块 | 主题 | 文件 |
|---|---|---|
| M11 | Catalog 全景与 Iceberg REST 协议 | [12-module-11-catalog-rest.md](12-module-11-catalog-rest.md) |
| M12 | Lake + Vector 三范式融合 | [13-module-12-lake-plus-vector.md](13-module-12-lake-plus-vector.md) |

### Part VI · 计算与查询引擎层
| 模块 | 主题 | 文件 |
|---|---|---|
| M13 | 批查询与流计算引擎 | [14-module-13-batch-stream-engines.md](14-module-13-batch-stream-engines.md) |
| M14 | OLAP 加速与事务扩展（Lakebase / HTAP） | [15-module-14-olap-lakebase-htap.md](15-module-14-olap-lakebase-htap.md) |

### Part VII · AI/ML 负载与业务流
| 模块 | 主题 | 文件 |
|---|---|---|
| M15 | ML 训练在湖上 | [16-module-15-ml-training.md](16-module-15-ml-training.md) |
| M16 | 向量检索与多模 RAG | [17-module-16-rag-multimodal.md](17-module-16-rag-multimodal.md) |
| M17 | 五大业务流实战 | [18-module-17-five-business-flows.md](18-module-17-five-business-flows.md) |
| M18 | Time-travel + Branch 工作流 | [19-module-18-time-travel-branch.md](19-module-18-time-travel-branch.md) |

### Part VIII · 生产化与选型
| 模块 | 主题 | 文件 |
|---|---|---|
| M19 | 生产化要点（维护 / 性能 / 可靠性 / 安全） | [20-module-19-productionization.md](20-module-19-productionization.md) |
| M20 | 选型决策框架与团队演进 | [21-module-20-decision-maturity.md](21-module-20-decision-maturity.md) |
| M21 | 综合案例与未来展望 | [22-module-21-case-future.md](22-module-21-case-future.md) |

---

## 仓库结构

```
course/
├── 00-outline.md                 # 课程大纲与写作指引
├── 01-module-00-*.md ~ 22-module-21-*.md   # 21 个模块正文
├── 99-final.md                   # 合并后的最终交付文件（PDF-ready）
├── datalake-course.pdf           # 全课程 PDF 导出
└── README.md                     # 本文件
```

- **单模块阅读**：直接打开对应的 `NN-module-MM-*.md`。
- **通读全文**：阅读 [99-final.md](99-final.md) 或 [datalake-course.pdf](datalake-course.pdf)。
- **写作规范**：见 [00-outline.md](00-outline.md) 的"每模块体例"与"写作原则"。

---

## 体例与写作原则

每模块约 3000–5000 字，遵循固定体例：**开篇 Why → 主体 How（架构图 / 算法 / 代码 / 配置）→ 横比表 / 决策矩阵 → 陷阱与边界 → 参考文献**。

论述遵循以下原则：

- 每个论断尽量标注 spec / paper / wiki 来源，如 `[iceberg-spec §5.2]`、`[lakehouse-cidr-2021]`。
- 区分"协议规定"（必须 / 应当）与"实现选择"（通常 / 可以）。
- 区分"v2 已有"与"v3 新增"，v3 新特性显式标注 `[v3]`。
- 不回避争议：spec 矛盾或社区未决处明确指出。
- 不堆砌：一张图能说清的不写三段，一个表能对比的不写五段。

---

## 来源策略（按可信度排序）

1. **一级** —— 官方 spec 原文（Iceberg / Puffin / REST Catalog / Lance format / Parquet / Delta / Hudi / Paimon / Nessie / Polaris / Unity Catalog）
2. **二级** —— Lakehouse Wiki、Wikipedia、各项目官方文档
3. **三级** —— 学术论文（CIDR / SIGMOD / VLDB / TKDE / ICLR）
4. **四级** —— 厂商与工程博客、会议演讲
5. **补充** —— 网络搜索（仅当本地未覆盖时，显式标注 URL 与抓取日期）
