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
