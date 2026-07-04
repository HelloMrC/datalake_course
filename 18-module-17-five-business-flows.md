# Module 17 · 五大业务流实战

## 开篇 Why

前面 16 个模块拆解了从物理存储到向量检索的所有构件，但架构师真正的考验是把它们组装成端到端业务流。本模块用 5 个工业级流水线把整个生态串起来：CDC 入湖（OLTP → 湖）、BI 查询（湖 → OLAP）、流批统一（Paimon changelog → Iceberg）、RAG on Lake（湖 → LLM）、多模搜索（多模 → 跨模检索）。每个流给出 Mermaid 架构图、关键代码/SQL、参数调优、常见坑——这是从"会用某个组件"到"能交付业务"的关键一跃。

## 流一：CDC 入湖（Debezium / Kafka → Iceberg / Paimon）

### 业务场景

业务库（MySQL/PG）的变更需要实时同步到数据湖，供下游 BI、特征工程、AI 训练使用。要求：变更不丢不重（exactly-once）、延迟秒级、schema 演化跟随源端。

### 架构图

```mermaid
graph LR
    MySQL[(MySQL<br/>binlog)] --> DBZ[Debezium Connector<br/>Kafka Connect]
    PG[(PostgreSQL<br/>WAL logical)] --> DBZ
    DBZ -->|change event<br/>JSON/Avro| Kafka[Kafka<br/>topic=server.db.table]
    Kafka --> FL[Flink SQL Job<br/>消费 + 转换]
    FL -->|exactly-once sink| ICE[Iceberg Table<br/>partition=dt]
    FL -->|or Paimon sink| PAM[Paimon Table<br/>primary-key table]
    ICE -.小文件合并.-> MAINT[Maintenance<br/>rewriteDataFiles]
    style DBZ fill:#e8f5e9
    style FL fill:#fff3e0
    style ICE fill:#e3f2fd
```

### 关键机制

**Debezium 捕获变更** [`debezium__architecture.html`]：MySQL connector 用客户端库访问 binlog；PostgreSQL connector 读 logical replication stream（logical decoding）。每个变更事件含 before/after/source metadata（含 LSN/binlog position、txid、ts_ms），用于下游幂等与断点续传。默认一张表对应一个 Kafka topic，topic 名 = `server.db.table`，可用 Topic Routing SMT 重路由。

**初始快照** [`debezium__features.html` §Snapshots]：connector 启动时若 binlog/WAL 已被源端 GC，需先做 initial snapshot 再切换到流式消费。生产推荐 incremental snapshot——可在运行中触发，避免全库锁。

**Kafka 传输**：change event 序列化优先用 Avro（schema 在 Schema Registry 注册，下游 Flink 反序列化更稳）；JSON 简单但 schema 演化时易出问题。Topic 分区数 ≥ Flink sink 并行度，避免 rebalance。

**Flink exactly-once sink** [`apache-flink__iceberg-connector.html`]：FlinkSink `forRowData(input).append()` 写 Iceberg，依赖 Flink checkpoint 机制实现 exactly-once——checkpoint barrier 对齐时把待提交的 DataFile 元数据原子写入 Iceberg manifest。Checkpoint 间隔通常 1-5 分钟，太短产生小文件、太长增加故障恢复时数据重放成本。

### 关键 SQL/代码

```sql
-- Paimon 主键表（接收 CDC upsert）
CREATE TABLE paimon_cdc.orders (
  order_id BIGINT PRIMARY KEY NOT ENFORCED,
  user_id BIGINT,
  amount DECIMAL(10,2),
  status STRING,
  op_time TIMESTAMP(3),
  dt STRING
) WITH (
  'connector' = 'paimon',
  'path' = 's3://bucket/warehouse/orders',
  'changelog-producer' = 'lookup',     -- input/lookup/full-compaction
  'merge-engine' = 'deduplicate',      -- 或 first-row / aggregation
  'file.format' = 'parquet',
  'bucket' = '4'
);

-- Flink SQL 从 Kafka Debezium JSON 读 CDC 写 Paimon
INSERT INTO paimon_cdc.orders
SELECT
  CAST(data.order_id AS BIGINT) AS order_id,
  CAST(data.user_id AS BIGINT) AS user_id,
  CAST(data.amount AS DECIMAL(10,2)) AS amount,
  data.status,
  TO_TIMESTAMP(data.op_time) AS op_time,
  DATE_FORMAT(TO_TIMESTAMP(data.op_time), 'yyyy-MM-dd') AS dt
FROM kafka_dbz_orders
WHERE source.db = 'shop' AND source.table = 'orders';
```

Paimon 的 `changelog-producer` [`apache-paimon__spec-overview.html` §Terms] 是关键参数：

- `input`：直接用 Flink 输入的 CDC 记录（+I/-D/-U/+I），下游消费 changelog 文件即可。零额外开销但要求上游是真 CDC。
- `lookup`：commit 时 lookup 上一次状态生成完整 changelog（before+after），开销中等，最常用。
- `full-compaction`：在 full compaction 时 diff 出 changelog，开销最低但延迟最大（依赖 compaction 频率）。

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| Flink checkpoint 间隔 | 1-5 min | 太短小文件、太长恢复重放成本 |
| `target-file-size-bytes` | 256-512 MB | Iceberg rewriteDataFiles 目标 [`iceberg__maintenance.html` §compact-data-files] |
| `min-input-records-per-file` | 10000+ | Paimon 小文件避免 |
| `changelog-producer` | lookup | 平衡延迟与开销 |
| Kafka 分区数 | ≥ Flink sink 并行度 | 避免 rebalance + 空 topic 分区 |
| Debezium `snapshot.mode` | `incremental` | 不锁全表 |

### 常见坑

1. **小文件爆炸**：流式 sink 默认每次 checkpoint 写一批 data file，1 分钟一次 = 1440 文件/天/partition。必须有定时 `rewriteDataFiles` 合并 [`iceberg__maintenance.html`]——把小于 target-size 的文件 bin-pack 合并，建议 5-10MB 阈值触发。
2. **exactly-once 不等于 ordered**：Flink checkpoint 对齐后 sink 是 exactly-once，但同一 key 的多次变更可能在 checkpoint 内被 deduplicate/merge，下游看到的是最终态而非每次中间态——若要 changelog 流必须用 Paimon changelog-producer 而非 Iceberg append-only。
3. **schema 演化未跟上**：MySQL 加列后 Debezium 自动传播，但 Paimon/Iceberg 表 schema 未同步会报字段缺失。需用 ALTER TABLE 跟进；推荐 Avro + Schema Registry 自动 forward/backward 兼容。
4. **PostgreSQL logical decoding 插件选错**：`pgoutput` 是 PG10+ 默认但需 `replica_identity=full` 才能取 before；`wal2json` 老插件兼容性好但已不推荐新部署。

## 流二：BI 查询（Trino / StarRocks on Iceberg）

### 业务场景

数据已落 Iceberg，下游 BI 工具（Superset/Tableau/Looker）发起联邦 SQL 查询——典型为漏斗分析、留存分析、跨表 JOIN。要求秒级返回、隐藏 partition 演化、跨 catalog 联邦。

### 架构图

```mermaid
graph LR
    BI[BI Tool<br/>Superset] -->|JDBC| TRINO[Trino Coordinator]
    BI -.或.-> SR[StarRocks FE]
    TRINO -->|scan planning| CAT[REST Catalog<br/>Polaris/Unity]
    SR --> CAT
    CAT -->|manifest| ICE[(Iceberg<br/>data files on S3)]
    TRINO -->|worker scan| ICE
    SR -->|worker + 本地 cache| ICE
    TRINO -.联邦.-> PG[(PostgreSQL)]
    TRINO -.联邦.-> MYSQL[(MySQL)]
    style TRINO fill:#e8f5e9
    style SR fill:#fff3e0
    style CAT fill:#e3f2fd
```

### 关键机制

**Trino + Iceberg 联邦**：Trino 通过 `iceberg` connector 拿到 manifest 后做 scan planning——基于 manifest 的 partition 值与 file-level stats 做谓词下推，跳过不需要的 data file。Metadata cache 缓存 manifest 减少对象存储 round-trip。联邦通过 `catalog.schema.table` 直接跨源 JOIN（PostgreSQL + Iceberg + MySQL）。

**StarRocks + Iceberg 数据缓存**：StarRocks 作为 MPP OLAP，对 Iceberg 的访问同样先做 scan planning，但额外做两件事：(1) **locality 调度**——优先把 scan task 调度到持有 data file 副本的 BE 节点（同机柜对象存储或本地 NVMe cache）；(2) **向量化执行**——Native engine 用 SIMD 批量处理列数据，配合 data cache（64MB-1GB block）减少远程读。StarRocks 对比 Trino 在聚合查询上常快 3-10x。

### 关键 SQL

```sql
-- Trino: 跨源联邦查询 Iceberg + PostgreSQL
SELECT
  o.order_id, o.amount, u.user_name, u.region
FROM iceberg.shop.orders o
JOIN pg.users u ON o.user_id = u.user_id
WHERE o.dt BETWEEN DATE '2026-06-01' AND DATE '2026-06-30'
  AND u.region = 'CN-BJ';

-- StarRocks: 物化视图加速 Iceberg
CREATE MATERIALIZED VIEW mv_orders_daily
DISTRIBUTED BY HASH(dt) BUCKETS 8
REFRESH ASYNC EVERY 1 HOUR
AS
SELECT dt, user_id, COUNT(*) AS cnt, SUM(amount) AS total
FROM iceberg.shop.orders
GROUP BY dt, user_id;

-- 查询时直接命中物化视图
SELECT dt, SUM(total) FROM mv_orders_daily WHERE dt >= '2026-06-01' GROUP BY dt;
```

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| Trino `iceberg.metadata-cache-ttl` | 1h | manifest 缓存 |
| Trino `iceberg.max-partitions-per-scan` | 1000 | 防过大 scan |
| StarRocks `iceberg_cache` | 64GB+ | data cache 提速重复 scan |
| StarRocks 物化视图 | 异步 1h 刷新 | 复杂聚合预计算 |
| `rewriteManifests` | 每日 | 让 manifest 与查询谓词对齐 [`iceberg__maintenance.html` §rewrite manifests] |

### 常见坑

1. **scan planning 慢**：metadata 文件层级太深（manifest 多但小）导致 planning 数秒。`rewriteManifests` 按第一分区字段重组 data file → manifest 映射 [`iceberg__maintenance.html` §rewrite manifests]。
2. **Trino 联邦 JOIN 性能差**：跨源 JOIN 默认 broadcast，大表会 OOM。改用 colocated JOIN（同 partition key）或拆成两阶段。
3. **StarRocks 数据缓存命中率低**：partition 漂移（每天新 partition）让 cache 失效，需配合物化视图或调整 cache 淘汰策略。
4. **隐藏 partition 不生效**：Iceberg 的 hidden partitioning 依赖 transform（如 `days(ts)`），BI 工具直接 `WHERE ts = '2026-06-15'` 不会被识别。需用 `WHERE ts >= DATE '2026-06-15' AND ts < DATE '2026-06-16'` 形式。

## 流三：流批统一（Flink + Paimon changelog → Iceberg）

### 业务场景

实时流处理（Flink）产出的 changelog 需要与历史批数据合并，下游既要实时 dashboard 又要离线训练。传统 Kappa 架构靠重放 Kafka，问题是历史窗口太长（一年回放要几小时）；Paimon changelog 直接落湖 → Iceberg 接收重放，实现"流批一表"。

### 架构图

```mermaid
graph LR
    KAFKA[Kafka changelog] -->|Flink CDC| PAM[Paimon 表<br/>changelog-producer=lookup]
    PAM -->|changelog file| STREAM[流读<br/>实时 dashboard]
    PAM -->|snapshot| BATCH[批读<br/>Iceberg 镜像表]
    BATCH --> ICE[Iceberg<br/>接收重放]
    PAM -.快照导出.-> ICE
    ICE --> DV[Deletion Vector<br/>row-level update]
    ICE --> TRAIN[ML 训练<br/>time-travel]
    style PAM fill:#e8f5e9
    style ICE fill:#e3f2fd
    style DV fill:#fff3e0
```

### 关键机制

**Paimon changelog-producer** [`apache-paimon__spec-overview.html` §Terms]：Paimon 主键表 commit 时除了写 data file 还写 changelog file（含 +I/-D/-U 记录），下游 Flink/Paimon 流读 changelog 即可获得 CDC 流，无需重放 Kafka。三种 producer：`input`（用上游 CDC）、`lookup`（commit 时 lookup 历史）、`full-compaction`（compaction 时 diff）。

**Iceberg 接收 changelog 重放**：把 Paimon 的 changelog 当 CDC 流再 sink 到 Iceberg，Iceberg 用 row-level update + deletion vector 物化。Iceberg v3 引入 deletion vector——把被删行的 row position 写入 deletion vector（Puffin 文件），scan 时跳过，避免重写整个 data file。

**流批一表**：同一份数据，Paimon 流读（changelog file）→ 实时 dashboard；Paimon snapshot 批读 → 训练数据；或导出到 Iceberg 作为 BI 主线表。两边读写一致。

### 关键 SQL

```sql
-- Paimon 主键表带 changelog-producer
CREATE TABLE paimon_stream.user_events (
  event_id BIGINT PRIMARY KEY NOT ENFORCED,
  user_id BIGINT,
  event_type STRING,
  ts TIMESTAMP(3),
  dt STRING
) WITH (
  'changelog-producer' = 'lookup',
  'merge-engine' = 'deduplicate',
  'bucket' = '4',
  'file.format' = 'parquet'
);

-- Flink 流读 Paimon changelog 实时计算
INSERT INTO realtime_dashboard.da
SELECT user_id, COUNT(*) AS cnt, MAX(ts) AS last_seen
FROM paimon_stream.user_events /*+ OPTIONS('scan.mode'='from-snapshot') */
GROUP BY user_id, TUMBLE(ts, INTERVAL '1' MINUTE);

-- Flink 把 changelog 写到 Iceberg（接收重放）
INSERT INTO iceberg_mirror.user_events
SELECT * FROM paimon_stream.user_events /*+ OPTIONS('scan.mode'='from-snapshot-full') */;
```

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| `changelog-producer` | lookup | 平衡延迟与开销 |
| `scan.mode` | from-snapshot | 流读从指定 snapshot 开始 |
| Iceberg `write.distribution-mode` | hash | 同 key 同 writer 减少 merge |
| Iceberg deletion vector | 开启 | row-level update 不重写文件 |
| Flink source `scan.snapshot-id` | 上次 commit | 增量续读 |

### 常见坑

1. **changelog 不完整**：`changelog-producer=input` 但上游只是 append 流（无 -D/-U），下游看到只有 +I 无法做 CDC 聚合。改 `lookup` 或确保上游真 CDC。
2. **Iceberg row-level update 慢**：deletion vector 减少 rewrite 但 scan 时仍需 join，索引列密集更新场景需配合维护任务清理过期 DV。
3. **流批不一致**：流读的是 changelog file（含中间态），批读的是 snapshot（最终态），两边语义不同。下游聚合若是非幂等的（如 count distinct）需明确区分流/批口径。
4. **bucket 数影响并行度**：Paimon bucket 数决定写并行度上限，太少限制吞吐，太多 manifest 膨胀。经验：单 bucket 1-10GB 数据。

## 流四：RAG on Lake（Hybrid Search + Rerank + Time-travel corpus）

### 业务场景

企业知识库（文档、Wiki、工单）入湖后，LLM 通过 RAG 检索增强回答用户问题。要求：检索召回率高、答案有 grounding、可回归测试（用上周语料回答今天的问题以验证 prompt/模型变化）。

### 架构图

```mermaid
graph LR
    USER[用户问题] --> ENC[Query Encoder<br/>BGE-large]
    USER --> TOK[Tokenizer<br/>jieba]
    ENC --> ANN[Dense ANN<br/>LanceDB IVF-PQ]
    TOK --> BM[BM25<br/>Tantivy/ES]
    ANN --> TOP100[Dense Top100]
    BM --> TOP100S[Sparse Top100]
    TOP100 --> RRF[RRF k=60]
    TOP100S --> RRF
    RRF --> TOP50[Top50]
    TOP50 --> RERANK[bge-reranker-large]
    RERANK --> TOP10[Top10]
    TOP10 --> LLM[LLM 生成]
    LANCE[(LanceDB<br/>time-travel v8)] -.版本.-> ANN
    LANCE -.版本.-> BM
    style RRF fill:#e8f5e9
    style RERANK fill:#fff3e0
    style LANCE fill:#e3f2fd
```

### 关键机制

**向量存储** [`lance__readme.md` + `lance-format-table`]：用 LanceDB（或 Iceberg + Puffin 装向量 blob）存向量与原文。LanceDB 的优势是 first-class index + time-travel——同一张表多个版本对应不同语料快照，挂载 `version=8` 即用上周语料做检索。

**Hybrid Search** [`lakehouse-wiki__hybrid-search.md`]：BM25 + Dense 并行检索，RRF 融合。`score(d) = Σ 1/(k + rank_s(d))`，k=60。LanceDB 原生支持 hybrid query：

```python
import lancedb
db = lancedb.connect("s3://bucket/rag.lance")
table = db.open_table("docs", version=8)  # time-travel 到上周语料

results = (table.search(query_type="hybrid")
                .vector(query_vec)        # Dense (BGE-large 1024d)
                .text(query_text)         # BM25 (Tantivy FTS index)
                .limit(50)
                .to_pandas())
```

**Rerank** [`lakehouse-wiki__rerank.md`]：50 候选送 bge-reranker-large Cross-Encoder，输出 Top10 给 LLM。延迟预算 50-100ms。

**Time-travel corpus**：训练语料更新后想验证 prompt 变化对答案的影响，需控制变量——用上周 v8 语料回答今天的问题。LanceDB 挂 `version=8` 即可，无需重新部署。

### 关键代码

```python
from FlagEmbedding import FlagReranker
import lancedb

reranker = FlagReranker('BAAI/bge-reranker-large', use_fp16=True)

def rag_answer(query: str, corpus_version: int = 8) -> str:
    db = lancedb.connect("s3://bucket/rag.lance")
    table = db.open_table("docs", version=corpus_version)

    # Stage 1: hybrid recall
    candidates = (table.search(query_type="hybrid")
                       .vector(bge_encode(query))
                       .text(query)
                       .limit(50)
                       .to_pandas())

    # Stage 2: rerank
    pairs = [[query, c.content] for _, c in candidates.iterrows()]
    scores = reranker.compute_score(pairs)
    top10 = sorted(zip(candidates.iterrows(), scores), key=lambda x: -x[1])[:10]

    # Stage 3: LLM
    context = "\n\n".join([c.content for _, c in top10])
    return llm.generate(f"基于以下材料回答问题:\n{context}\n\n问题: {query}")
```

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| Dense candidate | Top100 | 召回要广 |
| Sparse candidate | Top100 | BM25 几乎零成本 |
| RRF k | 60 | 业界默认 |
| Rerank 候选数 | 50 | A100 上 bge-large ~80ms |
| Rerank TopK | 10 | 喂 LLM |
| Vector dim | 1024 | BGE-large |
| IVF num_partitions | √N | N = 总向量数 |

### 常见坑

1. **不加 rerank** [`lakehouse-wiki__rerank.md` §Pitfalls]：RAG 性能失败首因。任何调优前先加 rerank。
2. **dense + sparse 分数没归一化** [`lakehouse-wiki__hybrid-search.md` §Pitfalls]：直接相加结果失真，必须用 RRF 或先 Min-Max。
3. **time-travel 误用**：挂 `version=8` 但向量索引也在 v8 之后建——索引不会跨版本回滚，需确保 v8 当时已建好索引。
4. **embedding 模型版本漂移**：v8 时用 BGE-v1，v15 升级到 BGE-v2，两版本向量不可比。必须保留 v8 时所用模型版本字段。

## 流五：多模搜索（图/视频 embedding + 元数据过滤 + 跨模 join）

### 业务场景

电商/媒体平台要支持"以图搜图 + 文搜图 + 多模过滤"——用户上传商品图找相似商品；或用文字描述找相关视频片段；并叠加时间/标签/价格等元数据过滤。

### 架构图

```mermaid
graph LR
    QIMG[用户上传图] --> CLIPE[CLIP Image Encoder]
    QTEXT[用户文字] --> CLIPT[CLIP Text Encoder]
    CLIPE --> VEC1[query image_vec 512d]
    CLIPT --> VEC2[query text_vec 512d]
    VEC1 --> SEARCH[LanceDB Hybrid Search]
    VEC2 --> SEARCH
    SEARCH -->|元数据过滤<br/>tag/price/time| FILTER[Pre-filter]
    FILTER --> IVF[IVF_PQ on clip_vec]
    IVF --> TOP50[Top50]
    TOP50 --> RERANK[SigLIP Cross-Encoder]
    RERANK --> TOP10[Top10]
    TOP10 --> UI[返回结果 + 跨模 join 文本 caption]
    LANCE[(Lance 多模表<br/>image+caption+clip_vec+siglip_vec+tags)] --> SEARCH
    style SEARCH fill:#e8f5e9
    style RERANK fill:#fff3e0
    style LANCE fill:#e3f2fd
```

### 关键机制

**多模 embedding 入 Lance** [`lance__readme.md`]：用 Lance 的多模表存原图 bytes + caption + 多个 embedding 列 + 元数据列，Data Evolution 让新 embedding 列（如 SigLIP 升级）零拷贝追加。

**元数据作为列存**：tags、price、created_at 作为普通列存，查询时做 SQL 过滤（pre-filter）再向量检索，避免 ANN 后过滤导致 recall 暴跌。

**跨模 join** [`lakehouse-wiki__multimodal-retrieval-patterns.md` Pattern D]：图向量 + 文本向量多路召回，RRF 融合。同表多 embedding 列，单次 query 同时走多 ANN 索引。

### 关键代码

```python
import lancedb
import pyarrow as pa

# 1. 建表（多模多 embedding 列）
db = lancedb.connect("s3://bucket/multim.lance")
schema = pa.schema([
    ("asset_id", pa.int64()),
    ("image", pa.binary()),                          # 原图 bytes
    ("caption", pa.string()),
    ("clip_vec", pa.list_(pa.float32(), 512)),       # CLIP 跨模空间
    ("siglip_vec", pa.list_(pa.float32(), 768)),     # SigLIP 升级列
    ("tags", pa.list_(pa.string())),
    ("price", pa.float32()),
    ("ts", pa.timestamp("ms")),
])
db.create_table("assets", schema=schema, mode="overwrite")

# 2. 建索引（每个 embedding 列独立 IVF_PQ）
tbl = db.open_table("assets")
tbl.create_index("clip_vec", index_type="IVF_PQ",
                 num_partitions=256, num_sub_vectors=16)
tbl.create_index("siglip_vec", index_type="IVF_PQ",
                 num_partitions=512, num_sub_vectors=32)

# 3. 跨模检索：图向量 + 文字向量 + 元数据过滤
query_img_vec = clip.encode_image(user_image)
query_text_vec = clip.encode_text("红色连衣裙")

results = (tbl.search()
              .column("clip_vec").vector(query_img_vec)        # 图→图
              .where("price < 500 AND 'red' IN tags", pre=True)  # 元数据过滤
              .limit(50)
              .to_pandas())

# 4. Rerank（SigLIP 跨模 Cross-Encoder）
from transformers import AutoModel
reranker = AutoModel.from_pretrained("google/siglip-large-patch16-384")
# ... rerank top50 → top10
```

### 参数调优

| 参数 | 推荐值 | 说明 |
|------|--------|------|
| CLIP dim | 512/768 | OpenCLIP / SigLIP |
| IVF num_partitions | √N | 平衡 recall 与 scan 速度 |
| PQ num_sub_vectors | 16-32 | 越大越精确、压缩率越低 |
| Pre-filter | 必须开启 | 避免 ANN 后过滤丢结果 |
| 多模融合 | RRF | 跨模分数尺度不可比 |
| Rerank | SigLIP / BLIP-2 | modality-aware [`wiki-multimodal-patterns` Pattern F] |

### 常见坑

1. **ANN 后过滤**：先做 ANN 取 Top100，再用 SQL 过滤价格/标签 → 大量真实匹配被过滤掉，recall 暴跌。改 pre-filter 让 filter 先定位候选 partition 再做 ANN。
2. **多 embedding 列分数直接相加** [`lakehouse-wiki__multimodal-retrieval-patterns.md` §Failure Modes]：CLIP cosine 与 SigLIP cosine 尺度不同，必须 RRF 或归一化。
3. **预处理不一致** [`lakehouse-wiki__multimodal-embedding.md` §Preprocessing Consistency]：训练 224×224 推理 512×512、EXIF 未处理——embedding 质量崩。用模型配套 processor。
4. **图视频帧索引爆炸**：每帧一向量让索引规模×1000。视频场景必须做 shot segmentation + 关键帧 [`wiki-retrieval-granularity` §Video]。
5. **跨模 join 没有模态配额** [`wiki-multimodal-patterns` §Pattern D Failure]：text route 主导，image route 0 命中。每模态至少返回 N 个。

## 陷阱与边界

1. **五个流不是孤立**：流一 CDC 入湖是流二 BI 的前置；流三 Paimon changelog 给流四 RAG 提供时间语料；流五多模搜索依赖流一的元数据同步。架构师设计时画总体图，避免每个流独立设计导致重复工作。
2. **小文件是流的副产品**：所有流式写入（CDC、changelog sink）都产生小文件，必须配合 `rewriteDataFiles`/`rewriteManifests`/Paimon compaction 定时任务 [`iceberg__maintenance.html`]。
3. **exactly-once 不等于低延迟**：Flink checkpoint 间隔 1 分钟 = 端到端延迟至少 1 分钟。要秒级延迟必须用更短 checkpoint（牺牲小文件）或走 Paimon 流读 changelog（不经 checkpoint 提交）。
4. **time-travel 成本**：每个版本都有 metadata 文件，老版本不 expire 会让 metadata 膨胀。生产必须定期 `expireSnapshots` 清理 N 天前快照（但训练回归测试要的快照需保留 tag）。
5. **rerank 是延迟瓶颈**：所有 RAG/多模搜索的端到端延迟 80% 在 rerank 阶段。延迟敏感场景必须控制候选数（50 内）+ 用更小 rerank 模型。

## 参考文献

- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/debezium/debezium__architecture.html` [debezium-architecture]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/debezium/debezium__features.html` [debezium-features]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/flink/apache-flink__iceberg-connector.html` [flink-iceberg-connector]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__maintenance.html` [iceberg-maintenance]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-overview.html` [paimon-spec-overview]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/paimon/apache-paimon__basic-concepts.html` [paimon-basic-concepts]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/lance/lance__readme.md` [lance-readme]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__hybrid-search.md` [wiki-hybrid-search]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__rerank.md` [wiki-rerank]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__multimodal-retrieval-patterns.md` [wiki-multimodal-patterns]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__multimodal-embedding.md` [wiki-multimodal-embedding]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__retrieval-granularity.md` [wiki-retrieval-granularity]
