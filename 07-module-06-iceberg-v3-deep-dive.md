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
