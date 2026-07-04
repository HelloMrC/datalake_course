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
