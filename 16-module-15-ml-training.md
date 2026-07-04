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
