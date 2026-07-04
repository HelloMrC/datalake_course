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
