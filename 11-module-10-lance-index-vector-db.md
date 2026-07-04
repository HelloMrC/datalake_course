# Module 10 · Lance 索引族与独立向量 DB

> Part IV 索引与统计层 · 第 2 讲
> 来源：[lakehouse-wiki__hnsw] · [lakehouse-wiki__ivf-pq] · [lakehouse-wiki__diskann] · [lakehouse-wiki__quantization] · [lakehouse-wiki__ann-index-comparison] · [lakehouse-wiki__milvus] · [lakehouse-wiki__pgvector] · [lakehouse-wiki__vector-db-comparison] · [lakehouse-wiki__vector-database]

## Why · 湖原生索引与独立向量 DB 的边界

Module 9 讲的是"Iceberg 侧的索引与统计"——Puffin blob、Parquet BF 都依附于数据文件。这一讲反过来：**当向量成为主要负载时，索引该长在哪？** 两条路：

1. **湖原生索引**：索引和数据同居一处（Lance Format 把 vector index 作为 first-class 公民，与 fragments 共存；Parquet BloomFilter 字节级兼容）；引擎直接读，零服务化运维。代价：写多读少 / 大量 CRUD 时图结构维护成本高。
2. **独立向量 DB**：Milvus / Qdrant / pgvector 等独立系统，专门为向量检索设计，分布式 / 高 QPS / GPU 加速一应俱全。代价：与湖双写、一致性强迫症、运维复杂度。

[lakehouse-wiki__vector-database §五大派别] 把"向量数据库"分成五类：专用分布式 / 嵌入式湖原生 / 搜索引擎扩展 / 传统 DB 扩展 / 湖仓侧索引。本讲聚焦 Lance 的索引族（湖原生路径）和三个最有代表性的独立向量 DB（Milvus / pgvector / Qdrant），以及它们各自背后的算法：HNSW / IVF-PQ / DiskANN / 量化家族。读完应该能回答："我有 N 亿向量、Y GB 内存、Z ms 延迟目标，该选哪个？"

## How · 算法、对比、选型

### 1. Lance 索引族（湖原生路径）

Lance Format 把索引提升为**表级 first-class 对象**——和 fragments 同源、可版本化、可增量重建。索引族覆盖标量 + 向量 + 全文：

| 索引类型 | 解决的问题 | 关键设计 |
|---|---|---|
| **BloomFilter** | 高基数列等值查询 | 与 Parquet SBBF **字节级兼容**（同一组 SALT + XXH64），zone 粒度（~8192 行），支持 `rebuild_zones` 增量重建 |
| **Zone Map** | 范围剪裁 | 每 zone 存 min/max/null_count，类似 Parquet page statistics 但粒度更粗 |
| **BTree** | 范围 + 等值 | B+ 树，有序键 + row_id 列表，适合 `created_at BETWEEN ... AND ...` |
| **Bitmap** | 低基数列过滤 | 位图，每个值一个 bitmap，适合 `status = 'active'` |
| **Label List** | 多值标签过滤 | 倒排 value → row_id list，适合 `tags contains 'ai'` |
| **FTS (N-gram + BM25)** | 全文检索 | 倒排（Freq + Position + Skip list）+ BM25，支持 phrase / proximity |
| **HNSW / IVF-PQ** | 向量 ANN | 见 §2 / §3 |
| **System (Fragment Reuse / MemWAL)** | 系统级优化 | Fragment 复用索引 + 内存 WAL 加速写入 |

Lance 的工程化优势（vs Parquet 内 BF）：

1. **粒度可选**：zone（~8192 行）/ fragment / file 三档，不像 Parquet 锁死在 row group × column chunk
2. **first-class 索引**：索引本身是表元数据的一部分，commit 时事务化登记，可 time-travel
3. **增量重建**：`rebuild_zones` 只重写受影响 zone，不必整体重建
4. **与 row_id 联动**：Lance 的 row_id 是 first-class，索引引用 row_id；删除 = 标记 tombstone，索引照常工作

### 2. HNSW · 分层可导航小世界图（[lakehouse-wiki__hnsw]）

#### 2.1 算法直觉

HNSW = "向量版分层跳表"。Watts-Strogatz (1998) 证明："规则图 + 少量长边" → 任意两点 log(N) 步可达（六度分隔）。HNSW 把这个性质搬到向量空间：上层稀疏（长边）、下层密集（短边），从顶层 entry point 贪心下降。

```
Layer 2  ●────●─────────────────●         (稀疏, 长边)
         │    │
Layer 1  ●─●─●─●─●─────●─●                 (中密度)
         │ │ │ │ │     │ │
Layer 0  ●●●●●●●●●●●●●●●●●●●●●●●●●●       (全量, 短边)
```

每点按概率 `p^L`（`p ≈ 1/e`）出现在第 L 层，所以每升一层点数 ÷ e。

#### 2.2 查询流程

```
def search(query, ef, K):
    ep = entry_point
    for layer in reversed(range(max_layer)):
        ep = greedy_search_layer(query, ep, ef=1, layer)   # 上层 ef=1
    W = greedy_search_layer(query, ep, ef, layer=0)         # 底层用 ef
    return top_K(W, K)
```

- 上层只维护 1 个候选，快速跳到 query 邻域
- 底层 ef 控制 recall vs latency
- 总复杂度 O(log N) 步

#### 2.3 三个核心参数（[lakehouse-wiki__hnsw §Engineering Details]）

| 参数 | 含义 | 典型值 |
|---|---|---|
| **M** | 每点邻居数（双向） | 16-64 |
| **efConstruction** | 构建时搜索队列大小 | 100-500 |
| **efSearch (ef)** | 查询时搜索队列大小 | 16-512 |

调参直觉：M 决定图质量上限（离线决定）；ef 是 "recall vs latency" 在线旋钮。

#### 2.4 删除问题

HNSW 是图结构，删点会断边。两种方案：

| 方案 | 代价 |
|---|---|
| Tombstone 标记 | 查询跳过标记点；图结构不修，逐渐退化 |
| 周期性全量重建 | 干净但贵 |

生产实践：tombstone + 每周重建 L0。这就是 HNSW 在"频繁 CRUD"场景不如 IVF-PQ 的根本原因。

#### 2.5 内存估算

```
Total memory ≈ N × (d × 4 bytes  +  M × 8 bytes × 2)
             = N × (vector        +  graph)

Example: 100M × 768d float32 + M=32
   = 1e8 × (3072 + 512) = 358 GB   → 必须 IVF-PQ 或 DiskANN
```

#### 2.6 Filter-aware 三流派（[lakehouse-wiki__hnsw §Section 4]）

| 流派 | 机制 | 代价 | 代表 |
|---|---|---|---|
| Pre-filter | 先 SELECT 满足条件的子集，再 ANN | 子集小时退化 brute force | pgvector, Qdrant payload |
| In-filter | 图遍历时跳过不满足的点 | 最佳延迟/recall 平衡 | Qdrant（native）, Weaviate |
| Post-filter | 先 ANN 取 TopN，再过滤 | 过滤率高时返回 < K | 早期 FAISS |

经验：过滤选择性 > 90% → pre-filter；低选择性 → in-filter；简单场景 → post-filter + 大 TopN。

### 3. IVF-PQ · 倒排 + 乘积量化（[lakehouse-wiki__ivf-pq]）

#### 3.1 算法两段式

**IVF（Inverted File）**：k-means 聚成 `nlist` 个桶，每向量归到最近 centroid。查询：算 query 到所有 centroid 距离 → 选 `nprobe` 个最近桶 → 只在桶内搜。

**PQ（Product Quantization）**：把 D 维向量切 M 段，每段独立 k-means 到 256 个子中心（8-bit）。例：D=128, M=16 → 每段 8 维，原 512 字节 → 16 字节（32× 压缩）。

#### 3.2 ADC（Asymmetric Distance Computation）

查询时：

1. Query 切 M 段，每段算到 256 个子中心的距离 → M × 256 查找表
2. 文档向量压缩成 M 字节 `[c_0, c_1, ..., c_{M-1}]`
3. `Distance(q, doc) = Σ table[i][c_i]`——纯查表 + 累加，无乘加

设计动机：距离计算 O(M) 查表 vs O(D) 乘加，且 M 个查找表可 SIMD 并行。

#### 3.3 关键参数

| 参数 | 含义 | 典型 |
|---|---|---|
| `nlist` | IVF 桶数 | √N ~ 4√N |
| `nprobe` | 查询时扫的桶数 | 1-128 |
| `M` (PQ 段数) | 压缩粒度 | D/8 ~ D/4 |
| `nbits` | 每段位数 | 8（256 子中心）|

recall vs nprobe 典型曲线：nprobe=1 → 50%；nprobe=16 → 95%；nprobe=256 → 99%。

#### 3.4 100M × 768d 标准配方

```
nlist    = 16384       (~ √N)
nprobe   = 32          (recall ~97%)
M        = 96          (D/8, 更激进压缩)
nbits    = 8

→ 每向量压缩到 ~12 字节 · 内存 ~1.2 GB
```

#### 3.5 增量写入的弱点

PQ 的 codebook 是基于训练数据分布学的。新数据分布漂移 → 旧 codebook 失配 → recall 下降。生产实践：批构建最优；增量需要定期 retrain + 重建。

### 4. DiskANN · 磁盘友好的十亿级 ANN（[lakehouse-wiki__diskann]）

#### 4.1 设计动机

| 方案 | 1B × 768d 资源 |
|---|---|
| HNSW in-memory | 3 TB RAM → 必须分布式 |
| IVF-PQ (20× 压缩) | 150 GB RAM → 单机可行但精度下降 |
| **DiskANN** | ~200 GB NVMe + 30 GB 内存 → 单机高精度 |

DiskANN 把"绝大多数数据放 SSD"，内存只放 ~10% 的 PQ 压缩版 + 入口点。

#### 4.2 Vamana 图 + α-RNG 剪枝（[lakehouse-wiki__diskann §2]）

HNSW vs Vamana 对比：

| 维度 | HNSW | Vamana |
|---|---|---|
| 层数 | 多层（log N 层） | 单层 |
| 边选择 | 最近 M 邻居 | **α-RNG 剪枝** |
| 入口点 | 固定顶层 entry | 随机/指定 |
| 布局 | 散落指针 | **邻居 + 原向量打包** |
| 适配 | 内存 | SSD |

**α-RNG 剪枝**：对每个节点 v，候选邻居按距离排序。对每个候选 c：若 `dist(v, c) < α × dist(existing_neighbor, c)`，则加 c 为邻居；否则跳过（冗余）。效果：图稀疏但"覆盖方向完备"——少量跳数即达目标。`α=1.0` 是严格 RNG；2024 典型 `α=1.2-1.4`。

#### 4.3 磁盘友好布局

每个节点在 SSD 上的记录：

```
[node_id] [num_neighbors] [neighbor_id × K] [original_vector (float)]
```

一次 4KB 随机读：拿到当前节点的邻居列表 + 原始向量（做精确距离）。每跳 1 次 SSD 读 → 总查询 10-20 次 SSD 读。

#### 4.4 查询流程

1. 内存中用 PQ 版本快速找候选入口点
2. 从入口点贪心搜索：读 SSD 拿邻居 + 用 PQ 距离快速筛
3. 每 K 轮用原向量（读 SSD）做一次精确验证
4. ef 队列全是 visited → 终止，返回 TopK

总 SSD I/O：10-50 次随机读。

#### 4.5 硬件门槛（必读）

- **NVMe SSD 必备**：随机读 IOPS > 100k；SATA SSD 只有 ~10k，DiskANN 查询塌缩到 100ms+
- 推荐型号：Intel Optane / Samsung 980 Pro / Micron 9400
- 内存：数据总量 × d × 4 × 10-15%（PQ + 图元数据）
- **共享文件系统上的 NVMe**：I/O 延迟增加，影响查询——不要用

#### 4.6 变体

- **FreshDiskANN (2021)**：在线 insert/delete，memory delta + 后台合并
- **Filtered DiskANN (2023)**：带 metadata filter，支持 pre/in-filter
- **OOD-DiskANN**：query 分布 ≠ index 分布的场景

### 5. 量化家族（[lakehouse-wiki__quantization]）

四大类，压缩比 × 精度损失对偶曲线：

| 方案 | 压缩比 | Recall 损失 | 1 亿×1024 维内存 |
|---|---|---|---|
| float16 | 2× | ~0 | 200 GB |
| int8 SQ | 4× | 1-2% | 100 GB |
| int4 SQ | 8× | 3-5% | 50 GB |
| PQ (M=16, 8-bit) | ~256× | 5-10% | ~4 GB |
| Binary + rerank | ~32× mem + rerank | 恢复到 <2% | ~12 GB + 外部 rerank |
| Matryoshka 256 | 4× | 3-8% | 100 GB |
| Matryoshka 256 + int8 | 16× | 5-10% | 25 GB |

#### 5.1 SQ（Scalar Quantization）

每维 float32 → int8/int4，把 `[-1.0, 1.0]` 切 256 段（或 16 段）。最简单，几乎所有向量库都支持；几乎无精度损失（典型 Recall@10 下降 <2%）。生产 fallback：PQ 太激进就回退 SQ。

#### 5.2 PQ

见 §3。M 段独立 k-means。**OPQ**（PCA 旋转后再 PQ）+3-5% 精度；**FP8 PQ**（8-bit 浮点 codebook）精度更好。

#### 5.3 BQ（Binary Quantization）

每维只留符号位（1 bit），距离用 Hamming。1024 维 float32 (4KB) → 128 字节（32× 压缩）。**单独 BQ 质量差**（Recall 损 20-40%），但配合 rerank 两阶段：

```
Binary Hamming 粗召回 10,000 → float32 精修 1,000 → Rerank Top 10
```

这是 2024-2026 极致省内存的新范式。Cohere embed-v3/v4 / OpenAI text-embedding-3 / BGE-M3 都已支持。

#### 5.4 Matryoshka Embeddings（NeurIPS 2022，2024+ 主流）

训练时用嵌套维度损失，让同一向量的"前 64/256/512/1024 维"都是合法 embedding。可后截断——不必重训。OpenAI text-embedding-3 (1536/3072 → 256/512/1024)、Nomic Embed v1.5、BGE-M3、Jina v3 都支持。

**与其他量化正交可叠加**：Matryoshka 256 维 + int8 SQ = 16× 压缩。

#### 5.5 陷阱

- PQ codebook 必须在**自己数据子样**上训练，公开数据训出来的 codebook 在你的数据上 Recall 可能崩
- Binary 不配 rerank 等于自杀
- Matryoshka 截断后**必须重新 L2 归一化**，否则 cosine 距离错

### 6. 独立向量 DB 三大代表

#### 6.1 Milvus（[lakehouse-wiki__milvus]）

定位：分布式云原生向量数据库，亿到十亿规模主力。架构：Proxy + Coordinator(Root/Data/Query) + DataNode / QueryNode / IndexNode + Pulsar/Kafka + Object Storage。

- **甜区**：上亿向量 + 高并发 + 多租户 SaaS + 需要独立向量基础设施
- **2.4+ 新**：GPU index（CAGRA）、强化 Scalar Filtering；2.5+ 加 Full-Text Search (BM25)
- **反模式**：< 千万向量，运维成本超过收益——选 pgvector / LanceDB
- **生产关键**：index 策略 × segment 大小 × consistency level 组合决定 p99
- **Ops 复杂度**：8 个组件 + 外部依赖（Pulsar + 对象存储），至少 1-2 FTE 专职运维
- **一致性四档**：Strong / Bounded（默认）/ Eventually / Session；推荐 Bounded

#### 6.2 pgvector（[lakehouse-wiki__pgvector]）

定位：PostgreSQL 扩展。**"如果 PG 能搞定，就别上向量 DB"** 的代表。

- **甜区**：< 千万向量 + 已有 PG 主数据 + 需要向量 + 事务强一致
- **类型矩阵**：`vector(N)` / `halfvec(N)` (FP16) / `sparsevec(N)` / `bit(N)`（BQ 基础）
- **距离函数**：`<->` (L2) / `<#>` (Neg IP) / `<=>` (Cosine) / `<+>` (L1, 0.7+) / `<~>` (Hamming)
- **索引**：HNSW (0.5.0+) 生产默认；IVF-Flat 省内存
- **0.6-0.7+ 突破**：filter selectivity 自动评估——高选择性 seq scan + ANN，中等 HNSW filter-aware；逼近 Qdrant/Milvus 精度
- **迁移信号**：规模超千万 HNSW 内存吃不下；QPS 几千读副本也撑不住 → 上 Milvus

#### 6.3 Qdrant（[lakehouse-wiki__vector-db-comparison]）

定位：Rust 实现，**filter-aware 图搜索之王**。在图遍历期间做 metadata 过滤（不是 pre 也不是 post），latency/recall 平衡最佳。甜区：强结构化过滤（多租户 / 复杂 WHERE）+ 中等规模 + Rust affinity。

### 7. 选型决策（综合 [lakehouse-wiki__ann-index-comparison] + [lakehouse-wiki__vector-db-comparison]）

#### 7.1 索引选型速查

| 规模 | 内存预算 | 推荐 |
|---|---|---|
| < 1M | 不紧 | Flat |
| 1M-10M | 充足 | HNSW |
| 10M-100M | 紧 | IVF-PQ 或 HNSW + 量化 |
| 100M-1B | SSD 充足 | DiskANN |
| > 1B | 成本敏感 | DiskANN 或分片 HNSW |

#### 7.2 系统选型决策树

```
规模?
├─ < 千万 + 已有 PG ─────────────→ pgvector
├─ 千万 - 1 亿 ─── 湖仓一体化?
│   ├─ 是 · 数据在湖 ────────────→ LanceDB
│   ├─ 否 · 需强过滤 ─────────────→ Qdrant
│   └─ 否 · 要开箱模块 ─────────→ Weaviate
├─ 1-10 亿 ─── 运维预算?
│   ├─ 低 · 要托管 ─────────────→ Pinecone / Zilliz Cloud
│   ├─ 中 · 能建 SRE ────────────→ Milvus
│   └─ 高 · 自运维 ─────────────→ Milvus 自建
└─ 10 亿+ ───────────────────────→ Milvus 分布式
```

#### 7.3 100M × 768d 实测对比（[lakehouse-wiki__ann-index-comparison §Performance Numbers]）

| 索引 | 内存 | p99 延迟 | Recall@10 |
|---|---|---|---|
| Flat | 300 GB | 20s（不可行） | 100% |
| HNSW | 360 GB | 10-50 ms | 99% |
| IVF-PQ | 30-60 GB | 30-100 ms | 95-99% |
| DiskANN | 30 GB + 300 GB SSD | 5-15 ms | 99% |
| Binary + HNSW 精修 | 10 GB + 300 GB | 20-50 ms | 95% |

## 陷阱与边界

1. **"小规模上 Milvus 是过度"**（[lakehouse-wiki__milvus §5]）：千万以下用 Milvus 纯属浪费，组件复杂度 >> 收益。LanceDB / pgvector 是更轻的选择。
2. **HNSW M 调太大**（> 64）：内存爆 + 构建慢 + recall 边际收益递减。M=16 已经够好，M=64 只在硬 recall 需求时用。
3. **ef 不调**：用默认 10-16 → recall 只有 80-90%，业务感觉"向量检索不准"。ef=40 够，99%+ 要 ef=200。
4. **IVF-PQ 不 train 就 add**：IVF 必须先 train centroid；漏 train 直接报错或 recall 崩。
5. **nlist 调太大**：桶太多，找最近桶本身都贵。`nlist = √N ~ 4√N` 是经验上限。
6. **DiskANN 上 SATA SSD**：随机 IOPS 不够 → 性能塌缩到 100ms+。NVMe 是硬门槛，不是建议。
7. **Binary 不配 rerank**：单独 BQ 质量差到不能用，必须两阶段。
8. **Matryoshka 截断不重新归一化**：截断后向量模长变了，cosine 距离全错。
9. **PQ codebook 用公开数据训**：公开 benchmark（SIFT/GloVe/DEEP）分布规整，你的数据可能长尾聚集——codebook 失配，Recall 比论文低 10%+。**自家数据训 codebook** 是铁律。
10. **HNSW 频繁 UPSERT/DELETE 不重建**：图质量逐渐退化，recall 缓慢下降，半年后业务感觉"检索变差了"——通常发现得太晚。
11. **公开 benchmark 直接套**：自家数据分布不同，"自家数据 benchmark 比公开数据重要 10×"（[lakehouse-wiki__ann-index-comparison §Benchmark Pitfalls]）。
12. **Catalog 外包**：在向量 DB 里重建 user_id/权限/分类，不接湖——这是 Module 12 范式 C 的典型反模式，治理层应该统一到 Catalog。

## 参考文献

- [1] [lakehouse-wiki] HNSW · Hierarchical Navigable Small World. `/wikis/lakehouse-wiki__hnsw.md`
- [2] [lakehouse-wiki] IVF-PQ · 倒排 + 量化的 ANN 索引. `/wikis/lakehouse-wiki__ivf-pq.md`
- [3] [lakehouse-wiki] DiskANN · 磁盘友好的十亿级 ANN. `/wikis/lakehouse-wiki__diskann.md`
- [4] [lakehouse-wiki] Quantization · 向量压缩策略. `/wikis/lakehouse-wiki__quantization.md`
- [5] [lakehouse-wiki] ANN Index Comparison. `/wikis/lakehouse-wiki__ann-index-comparison.md`
- [6] [lakehouse-wiki] Milvus · 分布式向量数据库. `/wikis/lakehouse-wiki__milvus.md`
- [7] [lakehouse-wiki] pgvector · PostgreSQL 向量扩展. `/wikis/lakehouse-wiki__pgvector.md`
- [8] [lakehouse-wiki] Vector DB Comparison. `/wikis/lakehouse-wiki__vector-db-comparison.md`
- [9] [lakehouse-wiki] 向量数据库 · Vector Database. `/wikis/lakehouse-wiki__vector-database.md`
- [10] Malkov & Yashunin. *Efficient and robust approximate nearest neighbor search using HNSW*. 2016. arxiv.org/abs/1603.09320
- [11] Jégou et al. *Product Quantization for Nearest Neighbor Search*. TPAMI 2011.
- [12] Subramanya et al. *DiskANN: Fast Accurate Billion-point Nearest Neighbor Search on a Single Node*. NeurIPS 2019.
- [13] Kusupati et al. *Matryoshka Representation Learning*. NeurIPS 2022.
