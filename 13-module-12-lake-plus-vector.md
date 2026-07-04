# Module 12 · Lake + Vector 三范式融合

> Part V Catalog 与治理层 · 第 2 讲
> 来源：[lakehouse-wiki__lake-plus-vector] · [lakehouse-wiki__multimodal-retrieval-patterns] · [lakehouse-wiki__multimodal-embedding] · [lakehouse-wiki__retrieval-granularity]

## Why · 一体化的真正动机

BI 和 AI 跑在两套系统上是过去十年的默认——BI 在数仓 / 湖仓，AI 在独立向量 DB + ML 平台。但随着 AI 工作流越来越多地触及湖里原始数据，两套世界之间的 ETL shuttling 成了最大摩擦点（[lakehouse-wiki__lake-plus-vector §Why Integration]）。三个具体痛点：

1. **原始文档在湖里，embedding 在独立向量 DB**——双写 + 一致性风险。文档改了，embedding 没同步；embedding 模型升级，旧索引还在用旧版本。
2. **AI 模型要训练数据，这些数据已经在湖里**——为什么要从独立 DB 路由一遍？
3. **RAG 语料是 BI 事实表的一部分**——跨系统检索 + join 才能回答一个业务问题。

Lake + Vector 的命题：**不要搬数据——让湖支持向量就地检索**（[lakehouse-wiki__lake-plus-vector §Why Integration]）。本讲拆解三种落地范式、对比优劣、给出团队主张的过渡路径。

## How · 三范式、对比、新能力、陷阱

### 1. 三种落地范式

#### 范式 A · 向量沉入湖表（Iceberg + Puffin）

> [lakehouse-wiki__lake-plus-vector §Paradigm A]

Iceberg 把辅助索引（包括 HNSW / IVF-PQ 向量索引）放进 Puffin sidecar 文件，与 Parquet 数据文件同 location，由同一个 Manifest 引用。能理解 Puffin blob 的引擎直接做 ANN，不需要独立向量服务。

```
┌─────────────────────── Snapshot ───────────────────────┐
│   ┌───────────────── Manifest ──────────────────┐      │
│   │  data_files: [Parquet, Parquet, ...]         │      │
│   │  puffin_blobs: [HNSW/IVF-PQ index blob]      │      │
│   └──────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────┘
                  ↑
       Query Engine (Spark/Trino + Puffin reader)
```

- **Pros**：保留 Iceberg 生态（所有引擎可读）；索引和数据在同一表内共同演进；commit 事务化
- **Status**：Puffin 容器标准稳定；**向量索引 blob 类型社区推进中**（v3 spec 未正式纳入）。Module 9 详述。
- **典型场景**：Iceberg 事实表 + 向量规模 ≤ 千万 + 想要最少系统数；Puffin 工具链"相对新"可接受；向量查询 QPS 不极端

#### 范式 B · 多模原生湖表（Lance / LanceDB）

> [lakehouse-wiki__lake-plus-vector §Paradigm B]

Lance 从零设计为"多模态 + 向量 + 随机访问"——数据、向量索引、版本元数据统一在同一组 Fragments 内。LanceDB 作为嵌入式库直接打开对象存储；Spark / Ray 可读同一份 Fragments 做批处理和训练。

```
┌──────────────────── Object Storage ────────────────────┐
│   ┌──────────── Lance Fragments ──────────────┐        │
│   │  data + vector_index (integrated)         │        │
│   │  version metadata (time-travel native)    │        │
│   └───────────────────────────────────────────┘        │
│       ↑                            ↑                    │
│   LanceDB (embedded)          Spark / Python reader    │
└─────────────────────────────────────────────────────────┘
```

- **Pros**：原生为向量 + ML 训练设计；支持随机访问、向量索引、zero-copy 更新；多模态资产是 first-class 公民（image/text/audio 同表）
- **Cost**：生态比 Parquet 新
- **典型场景**：多模态资产多 + 训练任务重 + 向量规模 100M+；团队能接受 Lance 的新生态；有 Lance 格式运维能力

#### 范式 C · 独立向量 DB + 统一 Catalog

> [lakehouse-wiki__lake-plus-vector §Paradigm C]

保留 Milvus / Qdrant 作为向量层（强在规模 + 高 QPS），但用 Unity / Polaris / Gravitino 统一 Catalog，把 Iceberg 表和向量 Collection 纳入同一个治理视图（权限、血缘、发现）。

```
┌──── Unity / Polaris / Gravitino Catalog ────┐
│   catalog.schema.table       (Iceberg)       │
│   catalog.schema.vector_idx  (Milvus/Qdrant) │
│   catalog.schema.model       (MLflow)        │
└──────────────────────────────────────────────┘
        ↑                          ↑
   BI Engine                  AI Application
```

- **Pros**：继续用成熟向量 DB 能力（分布式、高 QPS、GPU 索引）
- **Cost**：仍是两套存储系统；Catalog 只"对齐"它们
- **典型场景**：已在跑 Milvus/Qdrant + 大规模 + 不想换；现存向量 DB + 新 Catalog 可共存；治理层升级比物理迁移更经济

### 2. 三范式对比表

| 维度 | A · Puffin blob | B · Lance 原生 | C · 独立 DB + Catalog |
|---|---|---|---|
| 数据存储 | Parquet + Puffin sidecar | Lance Fragments | Iceberg + Milvus/Qdrant |
| 索引地位 | Puffin blob（事务化） | first-class（同 fragment） | 独立系统（外部引用） |
| 多模态资产 | 弱（向量只是 blob） | 强（image/text/audio 同表） | 中（Catalog 联邦） |
| 治理 | Iceberg 同源 | Lance 同源 | Catalog 统一视图 |
| 引擎生态 | 所有 Iceberg 引擎 | Lance reader（Spark/Trino/DuckDB 适配中） | 各引擎独立 |
| 一致性 | snapshot 隔离 | Lance 快照 | 最终一致（双写） |
| 增量写入 | 重写 blob | zero-copy 更新 | 向量 DB 异步同步 |
| 运维复杂度 | 低（无新系统） | 中（Lance 格式） | 高（向量 DB + Catalog） |
| 适用规模 | ≤ 千万 | 千万-亿 | 亿-十亿+ |
| 状态 | v3 spec 未纳入向量 blob | Lance 格式 2024+ 成熟 | 生产可用 |

### 3. 决策框架（[lakehouse-wiki__lake-plus-vector §Decision Framework]）

| 你的情况 | 推荐范式 | 前提假设 |
|---|---|---|
| Iceberg 事实表 + 向量 ≤ 千万 + 想最少系统 | **A (Puffin)** | Iceberg 生态已部署；Puffin 工具链"相对新"可接受；向量 QPS 不极端 |
| 多模态资产多 + 训练任务重 + 向量 100M+ | **B (Lance/LanceDB)** | 团队能接受 Lance 新生态；有 Lance 格式运维能力 |
| 已在跑 Milvus/Qdrant + 大规模 + 不想换 | **C (Catalog 统一)** | 现存向量 DB + 新 Catalog 可共存；治理层升级比物理迁移经济 |

**三范式不互斥**——一家公司可以 A + C 共存（高频小向量表用 Puffin；大规模多模态向量用独立 DB；通过 Unity/Polaris 统一注册）。

### 4. 团队主张（[lakehouse-wiki__lake-plus-vector §Decision Framework]）

> 这是团队主张，不同意的人可以只采用客观的三范式分析

针对"BI + AI 共存 + 多模态为主线"的中大型团队：

- **短期稳态（L1-L2）**：范式 **C**（Iceberg + LanceDB/Milvus 独立 + Unity Catalog/Polaris 统一）
- **长期目标（L2-L3）**：范式 **B**（Lance 作为多模态主向量，依据 ADR-0003）
- **过渡路径**：**C → B**（治理统一先行，物理整合在后）

**理由**：直接跳 B 的风险是 Lance 生态尚未完全成熟（Spark/Trino/DuckDB 适配仍在扩展）；先 C 把治理统一掉，等 Lance 格式被更多引擎原生支持后再物理迁移，业务感知最小。纯 BI / 纯 LLM / 纯经典 ML 团队不需要遵循这个建议。

### 5. 一体化带来的新能力（[lakehouse-wiki__lake-plus-vector §New Capabilities]）

#### 5.1 跨模 join

SQL `JOIN ON vector_distance` 让向量检索和结构化表 join 同一句：

```sql
SELECT i.asset_id, i.caption, d.title, vector_distance(i.clip_vec, ?) AS sim
FROM images i
JOIN docs d ON i.asset_id = d.cover_image_id
WHERE i.kind = 'photo' AND d.visa_status = 'public'
ORDER BY sim DESC
LIMIT 10;
```

意义：BI 工具（Superset / Tableau）可以直接做"以图搜图 + 关联文档"的报表，不用专门起一个向量服务。

#### 5.2 Time-travel RAG

"用上周语料回答问题"——回归测试 RAG 系统时，语料快照固定才能做可复现评估。Iceberg / Lance 都有原生 time-travel，Catalog 一致后 RAG 引擎可以直接指定 snapshot-id 取当时语料 + 当时索引。

#### 5.3 单一权限模型

Unity / Polaris 管 1 套 ACL，向量表也受益。一条 `GRANT SELECT ON prod_ai.recommender.item_embedding TO recall_team` 同时管 Iceberg 表和 Milvus Collection（通过 Catalog 同步）。不再"在向量 DB 里重建 user_id/权限/分类"——那是 Module 10 反复提到的反模式。

#### 5.4 流批统一 embedding 刷新

Paimon changelog → 新 embedding → 自动索引重建。一体化后，CDC 流进来的新文档触发 embedding 计算并自动重建 Puffin blob 或 Lance fragment，无需独立的 ETL pipeline。

### 6. 多模态场景的检索架构（[lakehouse-wiki__multimodal-retrieval-patterns]）

一体化后，多模态检索的 6 种架构 pattern 落到湖上：

| Pattern | 描述 | 落地建议 |
|---|---|---|
| A · 同模检索 | 单模态单 embedding 单 ANN | 文本 RAG（BGE→HNSW）默认 |
| B · 跨模文搜图 | 文本 embedding 查图像空间（CLIP 式） | "sunset on beach"→海滩图片 |
| C · 多模统一空间 | 所有模态映射到同一空间（ImageBind） | 研究级，非生产默认 |
| D · 模态分区多路召回 | 每模态独立 ANN + 融合 | **生产默认** |
| E · ColBERT/ColPali 多向量 | 每对象多向量 + late interaction | 精度最高，成本最高 |
| F · 多阶段 rerank | 粗召回 → modality-aware rerank | 所有 pattern 的通用增强 |

**5 种融合策略**：

1. **RRF**（Reciprocal Rank Fusion）：`score(d) = Σ 1/(k + rank_s(d))`，无参数，跨模态稳健，**默认选择**
2. **Weighted Sum**：`α·text + β·image + γ·audio`，需归一化，上限更高但要调参
3. **Score Normalization**：Min-Max / Z-score，异质 ANN 输出必做
4. **Query-Aware Fusion**：检测 query 模态动态调权重
5. **Rerank Fusion**：所有路 → Cross-Encoder，质量最高延迟最大

**关键失败模式**：

- **Pattern B 失败**：CLIP 文本侧太强，"cat on beach" 返回任何 beach 图，猫在哪不知道。对策：视觉细粒度模型 + rerank
- **Pattern C 失败**：image↔text 对齐成熟，image↔audio 弱一个数量级。ImageBind 系列在非图文对齐上不可靠。对策：Pattern D 分模态独立模型
- **Pattern D 失败**：模态召回不平衡——文本路返回 Top-10 全文本，图像路 0 张。原因：score 尺度不同，文本路 dominate。对策：归一化 + RRF + per-modality quota
- **Pattern E 失败**：每对象 10-100× 向量数，索引爆。对策：仅用于高价值场景
- **Pattern F 失败**：Cross-Encoder / VLM rerank 每 query 加 50-500ms，实时高 QPS 场景不行。对策：限候选数 + 小 rerank 模型

### 7. 多模态 embedding 的工程契约（[lakehouse-wiki__multimodal-embedding]）

**核心澄清**：CLIP/SigLIP/ImageBind 让多模态共享空间看起来容易，但生产检索必须认清：

- 跨模态对齐质量不均——image-text 对齐 ≠ image-audio 对齐（差一个数量级）
- 统一空间内距离可比性弱语义——相似度值可能不反映人类直觉
- 生产通常用**多 embedding 列**（CLIP + BGE + CLAP 各一列）+ Pattern D 多路召回
- 统一空间是探索方向，**不是生产默认**

**多 embedding 列的湖表典型布局**：

```sql
CREATE TABLE multimodal_assets (
  asset_id     BIGINT,
  kind         STRING,                  -- image / video / audio / text
  raw_path     STRING,
  caption      STRING,
  tags         ARRAY<STRING>,
  clip_vec     VECTOR<FLOAT, 512>,      -- CLIP 多模态空间，跨模召回
  text_vec     VECTOR<FLOAT, 1024>,     -- BGE/Jina 长文本，精确文本语义
  audio_vec    VECTOR<FLOAT, 512>,      -- CLAP 音频空间
  ocr_text     STRING,                  -- OCR 走 BM25/text 路径
  embedding_model_version STRING,       -- 必要，便于升级
  ocr_model_version       STRING,
  ts           TIMESTAMP
) USING iceberg
PARTITIONED BY (kind, bucket(16, asset_id));
```

**关键点**：多 embedding 列 + model version 字段是生产默认，不是"一个 clip_vec 列搞定一切"。

**预处理一致性**（最常见生产坑）：

| 维度 | 错误 | 正确 |
|---|---|---|
| 图像分辨率 | 训练 224×224，推理 512×512 | 用 model preprocess 的 resize |
| 归一化 mean/std | ImageNet 归一化用在 OpenAI 模型 | 用 CLIPProcessor 等配套 |
| Tokenizer | HuggingFace 默认 vs CLIP tokenizer | 用 model 配套 |
| EXIF 旋转 | 手机竖拍当横拍 | ImageOps.exif_transpose |
| 色彩空间 | CMYK/灰度当 RGB | 统一转 RGB |
| GIF/动图 | 默认取首帧 | 按业务：首帧 / 中帧 / 多帧聚合 |

**长文本限制**：CLIP 文本侧只支持 77 token，长文必须 chunk 或用长文本 embedding 模型。建议文本用 BGE/Jina 独立列 + 图像用 CLIP 独立列，**不要硬塞长文本进 CLIP 文本侧**。

### 8. 检索粒度是第一性问题（[lakehouse-wiki__retrieval-granularity]）

> "检索什么单位比选 HNSW 还是 IVF 更重要"——粒度错了，任何 ANN 索引都救不了

**粒度 × 模态矩阵**：

| 模态 | 可选粒度 |
|---|---|
| 文本 | 文档 / 章节 / 段落 / 句子 / token |
| 图像 | 整图 / Patch grid (14×14) / ROI（检测后） |
| 视频 | 整段 / 镜头 / 关键帧 / 帧 / 时段 (10s) |
| 音频 | 整段 / 说话人段 / 句子（ASR）/ 时段 |
| 文档（PDF/PPT） | 文件 / 页 / Block（版面）/ 图文对 / 表格 |

**决策三角**：粗粒度（recall 难定位 + 索引小 + rerank 便宜）vs 细粒度（recall 精确 + 索引大 + rerank 贵）。

**两个生产范式**：

- **范式 A · 粗粒度 + rerank 精修**：整文档/整视频级索引 → 粗召回 Top-100 → rerank/LLM 二阶段定位。适用：索引预算紧 + 两阶段成本可接受
- **范式 B · 细粒度 + 高质量召回**：段落/镜头/帧级索引 → 直接召回 Top-10 → 返回精确片段 + 原对象 ID。适用：质量要求极高 + 索引预算充足

**业务对齐原则**：粒度必须对齐用户提问形式。"哪一页有发票"→ 页级；"哪个段落说 X"→ 段落级；"哪一帧出现 X"→ 帧级。粒度错配 = UI 显示混乱 + 业务抱怨。

**迁移成本**：粒度是硬设计——索引建好后改粒度 = 重新切分 + 重新算 embedding + 重建索引。亿级 embedding 重算可能要 GPU-month 级资源。**上线前用 Golden Set 测不同粒度**，别等上线后才发现错了。

### 9. 范式 B 的 Lance 工程化优势

回到 Lake + Vector 主线，范式 B 之所以是长期目标，是因为 Lance 在多模态上的工程化优势：

1. **多模态 first-class**：image/text/audio 同表，不像 Parquet 要把向量当 binary 列
2. **zero-copy 更新**：fragment 级零拷贝，CRUD 不必重写整文件
3. **原生 time-travel**：版本元数据和 fragment 同源，RAG time-travel 自然落地
4. **随机访问**：ML 训练时随机采样 row，Parquet 要全文件 scan，Lance 直接跳到目标 row
5. **索引 + 数据同 location**：查询不必跨系统，单引擎搞定

代价：Lance 生态比 Parquet 新（Spark / Trino / DuckDB 适配仍在扩展）；分布式能力仍在补；高频 upsert 不如 Qdrant/Milvus。

## 陷阱与边界

1. **过早一体化**（[lakehouse-wiki__lake-plus-vector §Pitfalls]）：向量规模小、场景简单时，独立向量 DB + 批同步就够。"一体化"不是越大越好，要看业务负载。
2. **Catalog 成新瓶颈**：一体化后所有访问过 Catalog，commit 吞吐成为关键。预估 commit QPS 上限，必要时按业务线拆 Catalog。Module 11 详述。
3. **版本协议漂移**（[lakehouse-wiki__lake-plus-vector §Pitfalls]）：Lance / Puffin / Iceberg Vector 支持协议都在演进，升级路径要密切监控。范式 A + C 共存时尤其要注意 Puffin blob 类型未进 v3 spec 的状态。
4. **ImageBind 当生产**（[lakehouse-wiki__multimodal-embedding §不要尝试]）：研究级，非图文对齐太弱，生产风险高。
5. **单 CLIP 列包打天下**：CLIP 文本侧 dominate，视觉细节丢失；多模态生产默认是多 embedding 列 + Pattern D 多路召回。
6. **Pattern D 不做 score normalization**：一路 dominate 整个融合结果；RRF 或归一化必做。
7. **CLIP 文本侧硬塞长文**：77 token 上限，长文必须 chunk 或换长文本模型。
8. **Matryoshka 截断不重新归一化**：截断后向量模长变了，cosine 距离全错（Module 10 已述）。
9. **粒度迁移被低估**：粒度是硬设计，上线后发现错要重算 embedding 重建索引；上线前用 Golden Set 测。
10. **业务对齐被忽视**：用户问"哪一页"你按"段落"索引，UI 显示混乱；粒度必须对齐用户提问形式。
11. **embedding 版本不管理**：模型升级 → 索引要重建 → 业务要双写 → 切流量。embedding_model_version 字段是必备，不是可选。
12. **预处理不一致**：训练 224×224 / 推理 512×512；ImageNet 归一化用在 OpenAI 模型——一个错误全链路偏。生产 pipeline 加抽样校验：100 张图的预处理结果和参考实现比对，确保完全一致。
13. **数据 double write 没对账**（[lakehouse-wiki__vector-database §8 陷阱]）：湖 + 向量库双写经常漂移；最好让向量库以湖为源（增量同步），而不是各自独立写入。
14. **跳过 B 直接到 B 的风险**：Lance 生态未完全成熟（Spark/Trino/DuckDB 适配中）；先 C 后 B 是更稳的过渡，业务感知最小。

## 参考文献

- [1] [lakehouse-wiki] Lake + Vector 融合架构 · 三范式对比. `/wikis/lakehouse-wiki__lake-plus-vector.md`
- [2] [lakehouse-wiki] Multimodal Retrieval Architecture Patterns. `/wikis/lakehouse-wiki__multimodal-retrieval-patterns.md`
- [3] [lakehouse-wiki] Multimodal Embedding · 原理 + 失败模式 + 边界. `/wikis/lakehouse-wiki__multimodal-embedding.md`
- [4] [lakehouse-wiki] Retrieval Unit / Chunking Granularity · 检索粒度. `/wikis/lakehouse-wiki__retrieval-granularity.md`
- [5] [lakehouse-wiki] Vector Database · 向量数据库. `/wikis/lakehouse-wiki__vector-database.md`
- [6] [lakehouse-wiki] Catalog 策略 · 选型决策树. `/wikis/lakehouse-wiki__catalog-strategy.md` (Module 11 联动)
- [7] *The Composable Data Stack* (a16z / Databricks blogs)
- [8] Iceberg Vector Search proposal (community discussion)
- [9] LanceDB blog "Why we built Lance"
