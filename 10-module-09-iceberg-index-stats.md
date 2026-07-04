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
