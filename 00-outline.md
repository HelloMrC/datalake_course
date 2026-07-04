# AI 数据湖生态架构课程 · 大纲与写作指引

> 版本：v1.0 · 2026-07-01
> 目标读者：资深架构师
> 体量：完整版 21 模块，预计 ~8 万字
> 节奏：全文一次性交付

## 课程目标

学完本课程后，学习者应当能够：

1. **理解"AI 数据湖"的演进动机**：从数据仓库 → 数据湖 → 湖仓一体 → AI 数据湖的四代演进，以及 BI / AI 双栈架构的核心痛点。
2. **建立 8 层生态架构心智模型**：物理存储 → 文件格式 → 表格式 → 索引与统计 → Catalog 与治理 → 计算与查询引擎 → AI/ML 负载 → 业务流。
3. **深入掌握两条主线表格式**：
   - **Iceberg v3**（BI / SQL 主线）：14 类元素全解 + v3 八大新特性。
   - **Lance**（ML / 向量 / 多模主线）：File + Table + Index 三层解耦。
4. **能将架构映射到真实业务流**：CDC 入湖、BI 查询、流批统一、RAG、多模检索、ML 训练、time-travel 分支开发。
5. **掌握生产化要点与选型决策**：维护、性能、可靠性、安全、L1-L3 成熟度演进路径。

## 模块大纲（8 部分 · 21 模块）

### Part I · 全景与动机
- M0 为什么需要"AI 数据湖"
- M1 数据湖生态全景：8 层架构模型
- M2 两条主线对比：Iceberg（BI/SQL）vs Lance（ML/Vector）

### Part II · 基础层
- M3 物理存储与对象存储语义
- M4 列式文件格式族（Parquet / ORC / Avro / Arrow）

### Part III · 表格式层（核心模块）
- M5 湖表格式核心抽象（Snapshot / Manifest / OCC）
- M6 Iceberg v3 深度剖析（14 类元素 + 八大新特性）
- M7 Lance 深度剖析（File + Table + Index 三层）
- M8 横向对比与选型决策（Delta / Hudi / Paimon / Iceberg / Lance）

### Part IV · 索引与统计层
- M9 Iceberg 索引与统计生态（Puffin / Statistics / Bloom Filter 算法）
- M10 Lance 索引族与独立向量 DB（HNSW / IVF-PQ / DiskANN / Milvus / pgvector）

### Part V · Catalog 与治理层
- M11 Catalog 全景与 Iceberg REST 协议
- M12 Lake + Vector 三范式融合

### Part VI · 计算与查询引擎层
- M13 批查询与流计算引擎
- M14 OLAP 加速与事务扩展（Lakebase / HTAP）

### Part VII · AI/ML 负载与业务流
- M15 ML 训练在湖上
- M16 向量检索与多模 RAG
- M17 五大业务流实战
- M18 Time-travel + Branch 工作流

### Part VIII · 生产化与选型
- M19 生产化要点（维护 / 性能 / 可靠性 / 安全）
- M20 选型决策框架与团队演进
- M21 综合案例与未来展望

## 来源策略（按可信度排序）

1. **一级来源（最高优先级）**：`specs/` 下官方 spec 原文
   - Iceberg spec / Puffin spec / REST Catalog OpenAPI / View spec
   - Lance format（file / table / overview）
   - Parquet thrift / bloom-filter / encodings / encryption / page-index
   - Delta / Hudi / Paimon / Nessie / Polaris / Unity Catalog
2. **二级来源**：`wikis/lakehouse-wiki__*.md`（24 页）+ `wikis/wikipedia__*.html`（18 页）+ `docs/` 各项目官方文档
3. **三级来源**：`papers/` 学术论文（CIDR / SIGMOD / VLDB / TKDE / ICLR）
4. **四级来源**：`blogs/` + `talks/` 工业实践
5. **补充来源**：网络搜索（仅当本地未覆盖时，显式标注 URL 与抓取日期）

## 每模块体例（资深架构师版）

每模块约 3000-5000 字，包含：

- **开篇 Why**：本模块要解决的问题、与上下游模块的契约（200-400 字）
- **主体 How**：架构图 / 算法 / 代码 / 配置示例（2000-3500 字）
- **横比表 / 决策矩阵**：强化选型能力（300-500 字）
- **陷阱与边界**：常见误区、生产事故、协议演化风险（300-500 字）
- **参考文献列表**：本地来源文件路径 + 外部链接（100-200 字）

## 文件命名约定

- `00-outline.md` — 本文件
- `01-module-00-why-ai-datalake.md` ~ `21-module-21-future.md` — 21 个模块
- `99-final.md` — 合并后的最终交付文件（PDF-ready）

## 写作中的一些原则

- 每个论断尽量有 spec / paper / wiki 的来源标注，如 `[iceberg-spec §5.2]`、`[lakehouse-cidr-2021]`
- 区分"协议规定"与"实现选择"：协议规定用"必须/应当"，实现选择用"通常/可以"
- 区分"v2 已有"与"v3 新增"：v3 新特性显式标注 `[v3]`
- 不回避争议：当 spec 之间存在矛盾或社区讨论未决时，明确指出
- 不堆砌：能一张图说清的不写三段话；能一个表格对比的不写五段话
