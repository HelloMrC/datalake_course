# Module 16 · 向量检索与多模 RAG

## 开篇 Why

RAG（Retrieval-Augmented Generation）已成为企业 LLM 应用的标配架构，但"embedding + ANN + LLM"的极简理解在多模场景与生产规模下完全不够。资深架构师要面对的真实问题是：CLIP/SigLIP/ColPali/ColQwen 该用哪个？BM25 与 Dense 怎么融合？是否需要 Cross-Encoder 精排？多模 chunking 决策怎么权衡？这些问题的答案不在任何单一论文里，而是一组检索模式与融合策略的组合。

本模块梳理从单塔 CLIP 到多向量 late-interaction 的演进、Hybrid Search 的 RRF/Weighted/LTR 融合、Cross-Encoder 精排的延迟预算分配、检索粒度三角，以及多模 RAG 的 6 种架构模式与 5 类融合策略——为 Module 17 的 RAG on Lake 业务流奠定理论坐标。

## 主体 How

### 1. Embedding 模型谱系：从双塔到 late-interaction

多模检索的 embedding 演进可以拆成三个代际：

#### 第一代：CLIP 双塔对比学习

[`lakehouse-wiki__multimodal-embedding.md`]：CLIP（OpenAI 2021）开创双塔架构——文本塔 `f_t` 与图像塔 `f_v` 各自独立编码，训练目标是让匹配图文对在向量空间靠近（InfoNCE 对比损失）。[`openai__clip-icml-2021.pdf`] 是这一范式的奠基论文。

```
"小狗在沙滩跑" → Text Encoder → text_vec (768d)
图片         → Image Encoder → image_vec (768d)
                              ↓ cosine sim
                     InfoNCE 对比损失训练
```

CLIP 的工程优势：训练/推理时两塔独立，文档向量可离线预编码，ANN 索引成熟（HNSW/IVF-PQ 直接可用）。劣势：表达力受限于对比学习对齐，没有深层融合；对图中具体物体/属性的理解弱（学到的是"整体语义"）。CLIP 文本侧只支持 77 token，长文必须切分或换长文 embedding 模型 [`lakehouse-wiki__multimodal-embedding.md` §Long Text Limitations]。

#### 第二代：SigLIP 与规模友好

[`google__siglip2-arxiv-2025.pdf`]：SigLIP 把 InfoNCE 的 softmax 对比损失换成 sigmoid 损失。核心收益：不需要全局 batch 内的负样本配对，每对图文独立判断，对超大规模训练（batch size 数十万）友好。SigLIP 2 (2025) 进一步在评测集上的细粒度对齐质量超过 CLIP。

[`lakehouse-wiki__multimodal-embedding.md` §Mainstream Model Families]：SigLIP 在 2024+ 成为生产首选之一，对齐质量高于 CLIP，且训练规模化更容易。生态上仍在追赶 CLIP（OpenCLIP 库的覆盖仍最广）。

#### 第三代：ColBERT late-interaction → ColPali / ColQwen

[`stanford__colbert-sigir-2020.pdf`]：ColBERT 提出 late-interaction——query 与 doc 各自保留**多个 token 级向量**（而非压缩成单向量），检索时做 token 级 MaxSim 聚合。每个 query token 找到 doc 中相似度最高的 token，所有 query token 的最大相似度求和得到最终分数。

[`illuin__colpali-readme.md`]：ColPali 把 ColBERT 的思想搬到视觉文档检索：用 PaliGemma-3B 的 ViT 输出 patches 作为多向量表示，每页文档产生 ~768 个 patch 向量，query token 与所有 patch 做 MaxSim。关键收益：**绕过 OCR + layout 识别的脆弱流水线**——一个模型同时吃文本与视觉布局，PDF/扫描件/图表直接送进 VLM 出 embedding。

```
query:  [tok_1, tok_2, ..., tok_m]         (m × d)
doc:    [patch_1, patch_2, ..., patch_k]    (k × d, k≈768)

score = Σ_i max_j sim(query_tok_i, doc_patch_j)    # MaxSim
```

ColQwen2 / ColQwen2.5 是 ColPali 思想在 Qwen2-VL / Qwen2.5-VL 上的实现，支持动态分辨率；ViDoRe leaderboard 上 ColQwen2-v1.0 得 89.3、ColQwen2.5-v0.2 得 89.4 [`illuin__colpali-readme.md` §List of ColVision models]。代价是索引规模放大——每个对象不再是 1 个向量而是 k 个向量（k≈768），存储与计算成本是单塔的 10-100x。

#### 三代模型对比

| 模型 | 架构 | 向量/对象 | 索引成本 | 精度 | 典型场景 |
|------|------|----------|----------|------|---------|
| CLIP | 双塔 | 1 | 低 | 中 | 通用图文搜索 |
| SigLIP | 双塔 (sigmoid) | 1 | 低 | 中高 | CLIP 升级版 |
| ColBERT | late-interaction | ~数十 token | 中 | 高 | 文本 RAG |
| ColPali/ColQwen | late-interaction 视觉 | ~768 patch | 高 | 最高 | PDF/扫描件 RAG |

### 2. Hybrid Search：BM25 + Dense 融合

[`lakehouse-wiki__hybrid-search.md`] 的核心论断：**纯 Dense 漏关键词、纯 BM25 漏语义**。BEIR benchmark 上纯 dense NDCG@10 平均 0.47、纯 BM25 0.43、Hybrid 0.52-0.55、Hybrid+Rerank 0.58-0.62——Hybrid 比 single-path 提升 5-8 点，加 Rerank 再提升 5-7 点 [`lakehouse-wiki__hybrid-search.md` §Performance Numbers]。

典型失败场景：查询 `"HNSW M 参数的调优建议"`——纯 dense 召回泛泛的 ANN 文章，BM25 直接命中"HNSW M 参数"的精确文档；查询错误码 `"ERR_42389"`——dense 完全随机（错误码不在 embedding 训练集），BM25 字面精确命中。

三种融合策略（按生产成熟度排序）：

#### RRF (Reciprocal Rank Fusion)

[`lakehouse-wiki__hybrid-search.md` §RRF] 公式 `score(d) = Σ 1/(k + rank_s(d))`，k 通常取 60。只用 rank 不用 score，跨模态/跨系统都鲁棒。**生产默认首选**——零参数、对不同检索器分数分布差异不敏感。

```python
def rrf(rankings: list[list[str]], k: int = 60) -> list[tuple[str, float]]:
    scores = defaultdict(float)
    for ranking in rankings:
        for rank, doc_id in enumerate(ranking):
            scores[doc_id] += 1 / (k + rank + 1)
    return sorted(scores.items(), key=lambda x: -x[1])
```

劣势：丢失信号强度——rank=1 vs rank=2 的差异只有 1/61 vs 1/62，无法体现"明显更相关"。

#### Weighted Linear Fusion

`final_score = α · norm(dense_score) + (1-α) · norm(sparse_score)`，α 常取 0.5-0.7 [`lakehouse-wiki__hybrid-search.md` §Weighted Linear]。**必须做归一化**（Min-Max / Z-score），否则 dense 与 sparse 的 score 分布差异会让融合结果失真。上限比 RRF 高，但需调 α 且分数分布漂移时要重标定。

#### Learned Fusion (LTR)

把融合当作 learning-to-rank 问题，输入特征包括 dense_score、sparse_score、doc_length、freshness、clicks_ctr 等，训练 LightGBM/XGBoost [`lakehouse-wiki__hybrid-search.md` §Learned Fusion]。上限最高，但需标注数据持续迭代——通常是大厂搜索团队的方案。

#### 多模融合 5 类

[`lakehouse-wiki__multimodal-retrieval-patterns.md` §Multimodal Fusion Strategies] 把多模场景的融合策略归纳为 5 类：RRF、Weighted Sum、Score Normalization、Query-Aware Fusion（按 query 模态动态加权）、Rerank Fusion（全部送 Cross-Encoder 精排）。多模场景下不同 route 的 score 尺度差异极大（CLIP cosine vs BM25 vs CLAP），RRF 因不依赖 score 尺度成为多模默认。

### 3. Rerank：Cross-Encoder 精排

[`lakehouse-wiki__rerank.md`]：recall 与 rerank 的本质区别是 **Bi-Encoder vs Cross-Encoder**。recall 阶段 query 与 doc 独立编码（向量可预计算），rerank 阶段 query 与 doc 拼接 `[CLS] query [SEP] doc [SEP]` 一起过 Transformer，所有 attention 头交互，输出一个 relevance score。

代价：100 个候选 doc 就要跑 100 次 Cross-Encoder，比 Bi-Encoder 慢 100-1000x。所以两阶段架构是必然——recall 把百万级候选缩到 50-200，rerank 再精排到 5-10。

| 阶段 | 范围 | 模型 | 延迟 |
|------|------|------|------|
| Recall | 百万-千万候选 | Bi-Encoder (便宜) | 1-20ms |
| Rerank | 50-200 候选 | Cross-Encoder (贵) | 50-500ms |

主流模型族：bge-reranker（开源 SOTA，base/large/v2-m3/v2-gemma）、Cohere Rerank 3（云 API）、Jina Reranker v2（开源+API）、LLM-as-Reranker（RankGPT 等）[`lakehouse-wiki__rerank.md` §Model Family]。bge-reranker-v2-gemma (2B) 在 BEIR 子集上比纯 Dense 平均 +9 NDCG@10。

延迟控制公式：`rerank_latency = N_candidates × model_forward_time`。优化方向：减少候选数（200→50）、用更小模型（large→base）、batch 处理、INT8 量化（降 30-50%）、多卡并行。

黄金比例经验值：实时 RAG 用 recall Top20-30 → rerank Top5；标准 RAG 用 recall Top50-100 → rerank Top10；离线分析可 Top200-500 → rerank Top10。

### 4. 检索粒度决策三角

[`lakehouse-wiki__retrieval-granularity.md`] 强调：**"检索什么单位比选 HNSW 还是 IVF 更重要"**——粒度错了任何 ANN 都救不回来。粒度是硬设计，索引建好后改粒度意味着重新切分 + 重算 embedding + 重建索引，10 亿级 embedding 重算可能要 GPU-month。

粒度 × 模态矩阵：

| 模态 | 可选粒度 |
|------|---------|
| 文本 | Document / Section / Paragraph / Sentence / Token |
| 图像 | 整图 / Patch grid (14×14) / ROI (检测后) |
| 视频 | 整段 / Shot / 关键帧 / 帧 / 时间段 |
| 音频 | 整段 / 说话人段 / 句子 (ASR) / 时间段 |
| 文档 (PDF/PPT) | 文件 / 页 / Block / 图文对 / 表格 |

权衡三角：召回质量 vs 索引规模 vs rerank 成本。粗粒度难定位但索引小、rerank 便宜；细粒度精确定位但索引爆炸、rerank 贵。

两种生产范式：

- **范式 A：粗粒度 + rerank 精排**——索引整文档/整视频，stage 1 粗召回 Top100 文档，stage 2 rerank 或 LLM 二阶段定位具体段落/帧。适用于索引预算紧、文档级召回解决 80% 问题的场景。
- **范式 B：细粒度 + 高质量召回**——直接索引段落/shot/帧级，stage 1 直出精确单位 Top10。适用于质量要求极高、索引预算充足、需精确定位时间戳的场景。

业务对齐原则：用户问"哪一页"就索引到页级；问"哪一段"就索引到段落级——粒度与用户问题形式错位会让 UI 展示混乱 [`lakehouse-wiki__retrieval-granularity.md` §Business Alignment]。

### 5. 多模检索 6 种架构模式

[`lakehouse-wiki__multimodal-retrieval-patterns.md` §6 Architecture Patterns]：

```mermaid
graph TD
    A[Pattern A 同模检索<br/>text→text / image→image]
    B[Pattern B 跨模 text→image<br/>CLIP 双塔]
    C[Pattern C 统一空间<br/>ImageBind / LanguageBind]
    D[Pattern D 多路分模召回<br/>每模独立列+ANN→RRF]
    E[Pattern E 多向量 ColBERT/ColPali<br/>late-interaction]
    F[Pattern F 多阶段 rerank<br/>B/D粗召回→VLM精排]
    A --> F
    B --> F
    D --> F
    E -.高成本高精度.-> F
    style D fill:#e8f5e9
    style F fill:#fff3e0
```

| 模式 | 描述 | 优势 | 局限 |
|------|------|------|------|
| A 同模检索 | 单模态单 embedding 单 ANN | 最简单可靠 | 不能跨模 |
| B 跨模 text→image | CLIP 文本塔查图像塔 | 最常见多模 | 文本侧主导、视觉细节弱 |
| C 统一空间 | ImageBind 类全模统一 | any→any 检索 | 非图文对齐质量弱、非生产默认 |
| D 多路分模召回 | 每模独立列+ANN→融合 | **生产默认** | 需 score 归一 + 模态配额 |
| E 多向量 late-interaction | ColBERT/ColPali | 精度最高 | 索引 ×N、存储计算贵 |
| F 多阶段 rerank | B/D 粗召回→VLM 精排 | 通用增强 | rerank 延迟 50-500ms |

**生产推荐组合**：Pattern D（多路分模召回） + Pattern F（多阶段 rerank）作为默认；高质量文档检索场景用 Pattern E（ColPali）；同模纯文本 RAG 用 Pattern A。

### 6. 端到端 RAG 流水线

```mermaid
graph LR
    Q[User Query] -> ENC[Dense Encoder<br/>BGE/SigLIP]
    Q -> TOK[Tokenizer/Analyzer<br/>jieba/ik]
    ENC -> ANN[Dense ANN<br/>HNSW/IVF-PQ]
    TOK -> BM[BM25/SPLADE<br/>Inverted Index]
    ANN -> TOP100[Dense Top100]
    BM -> TOP100S[Sparse Top100]
    TOP100 --> RRF[RRF Fusion<br/>k=60]
    TOP100S --> RRF
    RRF -> TOP50[Fusion Top50]
    TOP50 -> RERANK[Cross-Encoder<br/>bge-reranker-large]
    RERANK -> TOP10[Top10]
    TOP10 -> LLM[LLM<br/>生成回答]
    style RRF fill:#e8f5e9
    style RERANK fill:#fff3e0
```

[`lakehouse-wiki__hybrid-search.md` §Latency Breakdown]：典型延迟——dense encode 20-50ms、dense ANN 5-20ms、sparse search 10-30ms、merge ~1ms、rerank(10 docs) 50-100ms，**总 100-200ms**。Rerank 是延迟瓶颈，整体延迟由候选数 × 模型 forward 时间决定。

### 7. 多模 embedding 列存布局

[`lakehouse-wiki__multimodal-embedding.md` §Storage Form on the Lake] 给出的生产典型多模表 schema：

```sql
CREATE TABLE multimodal_assets (
  asset_id     BIGINT,
  kind         STRING,                  -- image / video / audio / text
  raw_path     STRING,
  caption      STRING,
  tags         ARRAY<STRING>,
  clip_vec     VECTOR<FLOAT, 512>,      -- CLIP 跨模空间
  text_vec     VECTOR<FLOAT, 1024>,     -- BGE/Jina 长文
  audio_vec    VECTOR<FLOAT, 512>,      -- CLAP 音频
  ocr_text     STRING,                  -- OCR 抽取 → BM25 路径
  embedding_model_version STRING,       -- 必备，便于升级
  ocr_model_version       STRING,
  ts           TIMESTAMP
) USING iceberg
PARTITIONED BY (kind, bucket(16, asset_id));
```

关键生产经验：**多个 embedding 列共表 + 模型版本字段**，不是"一个 clip_vec 列搞定一切"。每条数据按其 kind 选择性填某几列，未填的为 NULL；embedding 模型升级时新版本走新列，老列保留以备回归。

## 陷阱与边界

1. **CLIP 文本侧 77 token 上限**：长文档塞进 CLIP 文本侧会被截断，embedding 质量崩坏。生产做法：长文用 BGE/Jina 独立列，CLIP 只做短 caption [`lakehouse-wiki__multimodal-embedding.md` §Long Text Limitations]。
2. **预处理一致性是头号生产坑**：训练 224×224 推理 512×512、用 ImageNet 归一化但模型要 OpenAI 归一化、EXIF 旋转未处理、CMYK/灰度图当 RGB——任一不一致都让 embedding 质量崩。生产 pipeline 必须用模型配套 processor 并加 sampled validation [`lakehouse-wiki__multimodal-embedding.md` §Preprocessing Consistency]。
3. **多路召回的模态不平衡**（Pattern D Failure）：text route 返回 Top10 全是文本对象，image route 0 张图。原因：两路 score 分布不同尺度，融合被一路主导。对策：score 归一化 + RRF + 每模态配额 [`lakehouse-wiki__multimodal-retrieval-patterns.md` §Failure Modes]。
4. **Pattern E 索引爆炸**：ColPali 每个对象 ~768 向量，10 亿文档 = 7680 亿向量，存储与计算都不可承受。生产只对高质量/罕见场景用 Pattern E，默认走 Pattern D [`lakehouse-wiki__multimodal-retrieval-patterns.md` §Failure Modes]。Token pooling 可降 66.7% 向量但保留 97.8% 性能 [`illuin__colpali-readme.md` §Token pooling]。
5. **不要在 Quality-critical 场景跳过 rerank**：[`lakehouse-wiki__rerank.md` §Pitfalls] 明确说"不加 rerank 是 RAG 性能失败的最常见原因"——调任何东西之前先加 rerank。
6. **粒度一旦定下迁移成本极高**：上线前必须用 Golden Set 比较不同粒度，否则上线后才发现错了已无法回头 [`lakehouse-wiki__retrieval-granularity.md` §Migration Cost]。
7. **ImageBind 类统一空间不要生产化**：非图文模态对齐质量比图文弱一个数量级，研究可以，生产风险高 [`lakehouse-wiki__multimodal-embedding.md` §Things Not to Attempt]。

## 参考文献

- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/multi-modal/openai__clip-icml-2021.pdf` [clip-icml-2021]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/multi-modal/google__siglip2-arxiv-2025.pdf` [siglip2-arxiv-2025]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/multi-modal/stanford__colbert-sigir-2020.pdf` [colbert-sigir-2020]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/papers/multi-modal/illuin__colpali-arxiv-2024.pdf` [colpali-arxiv-2024]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/multi-modal/illuin__colpali-readme.md` [colpali-readme]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__multimodal-embedding.md` [wiki-multimodal-embedding]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__multimodal-retrieval-patterns.md` [wiki-multimodal-patterns]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__hybrid-search.md` [wiki-hybrid-search]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__rerank.md` [wiki-rerank]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__retrieval-granularity.md` [wiki-retrieval-granularity]
