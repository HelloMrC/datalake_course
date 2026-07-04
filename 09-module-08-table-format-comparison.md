# Module 8 · 横向对比与选型决策

> Part III · 表格式层 · 第 4 模块
> 阅读前置：Module 5-7 湖表格式核心 / Iceberg v3 / Lance
> 下一篇：Module 9 Iceberg 索引与统计生态

## 开篇 Why（约 350 字）

Module 5-7 把每个表格式的内部机制讲透了。本模块换一个视角——**横比**：把 Delta / Hudi / Paimon / Iceberg / Lance 五大格式放在一起，对照"删除模型 / COW vs MOR / 元数据布局 / 索引地位 / 演化语义"五个维度，给出选型决策树。

为什么要横比？因为现实里没有"最好的表格式"，只有"最适合某条业务主线的表格式"。一家公司里 BI 主线（Spark + Trino + Snowflake）、流式主线（Flink + CDC + 实时仪表盘）、多模主线（向量检索 + RAG + ML 训练）共存，每条主线对应一个最优解，混用反而是常态。

本模块的选型框架基于一个核心判断：**表格式不是孤立技术选择，而是业务主线 + 引擎生态 + 团队成熟度的三元函数**。决策树要回答的不是"用哪个"，而是"哪条主线用哪个 + 怎么共存"。

## 主体 How

### 1. 五大格式总览

| 格式 | 起源 / 主导 | 主线场景 | 元数据布局 | 删除模型 | 索引地位 |
|---|---|---|---|---|---|
| **Delta** | Databricks（2017）| BI / SQL / Databricks 生态 | _delta_log JSON + checkpoint Parquet | DV（Roaring bitmap）| 表 features 中的 append-only/ deletionVector 等 |
| **Hudi** | Uber（2016）→ Apache | 流式 CDC / 增量处理 | .hoodie timeline（LSM tree）| COW / MOR（base + log file）| record index / bloom / secondary / expression |
| **Paimon** | Flink 社区（2022）→ Apache | 流式 / Flink 主线 | snapshot JSON + manifest Avro | DV + changelog 文件 | table index + file index 双层 |
| **Iceberg** | Netflix（2017）→ Apache | BI / SQL / 跨引擎 | metadata.json + manifest list + manifest | DV（v3）/ position（v2 deprecated）/ equality | Puffin blob（DV + theta sketch）|
| **Lance** | LanceDB（2023）| ML / 向量 / 多模 | manifest（protobuf）+ fragment × data file | DeletionFile（Arrow IPC / Roaring）| first-class（scalar / vector / FTS / system）|

来源：[delta-io__protocol §Overview]、[apache-hudi__tech-specs-1point0 §Overview / §Timeline / §Indexes]、[apache-paimon__spec-snapshot / §spec-manifest]、[iceberg-spec §Overview / §Deletion Vectors]、[lancedb__format-overview / format-table]。

### 2. COW vs MOR：写入与读取的根本权衡

COW（Copy-On-Write）与 MOR（Merge-On-Read）是所有表格式都要回答的"更新策略"问题 [apache-hudi__table-types §Table & Query Types]。

| 维度 | COW | MOR |
|---|---|---|
| 写入代价 | 高（更新一行要重写整个文件）| 低（追加到 log / DV）|
| 读取代价 | 低（直接读 base file）| 高（读时合并 base + log / 应用 DV）|
| 写放大 | 高 | 低 |
| 读放大 | 1.0 | >1.0 |
| 适用场景 | 读多写少 / 批 ETL | 写多读少 / 流式 / 频繁更新 |
| 数据新鲜度 | 低（commit 周期长）| 高（commit 频繁）|

来源：[apache-hudi__table-types §Comparison]。

#### 2.1 Hudi 的二元选择

Hudi 1.0 显式区分 COW 和 MOR 两种表类型 [apache-hudi__table-types]：

- **COW**：每次 update 产生新 base file 版本，read-optimized query 直接读最新 base。适合"读多写少 + 慢变"——批 ETL、数据仓库 on lake、参考表。
- **MOR**：update 写入 log file，定期 compaction 合并到 base；snapshot query 读时合并，read-optimized query 只读 base。适合"高频更新 + 近实时"——CDC、流式摄入、混合批 + 流。

#### 2.2 Iceberg / Delta / Paimon / Lance 的统一视角

Iceberg / Delta / Paimon / Lance 不显式区分 COW / MOR，但通过 `write.delete.mode` / `write.update.mode` / `write.merge.mode` 配置在两种语义间切换 [lakehouse-wiki__iceberg §TBLPROPERTIES]：

| 配置 | 行为 | 等价 |
|---|---|---|
| `copy-on-write` | 更新重写数据文件 | Hudi COW |
| `merge-on-read` | 更新写 DV / equality delete，读时合并 | Hudi MOR |

Iceberg v3 引入 DV 后，MOR 的读放大问题大幅缓解——DV 位图查找 O(1)，比 position delete 文件高效得多（见 Module 6 §2.9）。

#### 2.3 决策矩阵

| 业务模式 | 推荐 | 理由 |
|---|---|---|
| 批 ETL / 几小时一次 commit | COW（任意格式）| 写放大不是问题，读最优 |
| CDC 流式 / 分钟级 commit | MOR + DV（Iceberg v3 / Delta / Paimon）| 写最优，读放大可控 |
| 极高频更新（秒级）| Hudi MOR / Paimon | Iceberg / Delta 在秒级 commit 下 CAS 冲突频繁 |
| ML 训练数据（不更新）| Lance / Iceberg append | 不需要删除，append 路径最优 |

### 3. Position Delete vs Equality Delete vs Deletion Vector

三种删除模型的对比是表格式选型的"显微镜"——它直接决定高频更新场景的读写性能。

| 模型 | 格式 | 存储形式 | 应用代价 | 适用 |
|---|---|---|---|---|
| Position Delete File | Iceberg v2（v3 deprecated）| Avro/Parquet，按 (file_path, pos) | 读时合并多个 delete 文件 | GDPR 精准删除几行 |
| Equality Delete File | Iceberg v2 / Hudi | Avro/Parquet，按列值 | 读时嵌套循环匹配 | 流式 CDC（不知位置）|
| Deletion Vector | Iceberg v3 / Delta / Paimon / Lance | Roaring bitmap（Puffin / .bin / Arrow IPC）| O(1) 位图查找 | 通用删除 |
| Log File（base + log）| Hudi MOR | Avro/Parquet/HFile block | 读时 merge base + log | Hudi 原生流式 |

来源：[iceberg-spec §Position Delete Files / §Equality Delete Files / §Deletion Vectors]、[delta-io__protocol §Deletion Vectors]、[apache-hudi__tech-specs-1point0 §Log Format]、[lancedb__format-table §Deletion Files]。

#### 3.1 为什么 DV 在三大格式（Iceberg / Delta / Paimon）统一胜出

- **位图查找 O(1)**：position delete 文件多时要全扫合并；DV 一次 bitmap contains 查询完成。
- **每 data file 至多 1 个 DV**：reader 看到 DV 就忽略 position delete，逻辑简化 [iceberg-spec §Deletion Vectors]。
- **Roaring Bitmap 通用**：稀疏 / 稠密自适应压缩，对小批量删除既省空间又快。
- **跨格式协议兼容**：Delta DV 用大端 length + CRC（兼容 Iceberg Puffin `deletion-vector-v1`）[puffin-spec §deletion-vector-v1]：

  > Big endian values were chosen for compatibility with existing deletion vectors in Delta tables.

#### 3.2 Hudi 的 base + log 模型为什么不同

Hudi MOR 的"log file"不是单纯的删除文件，而是**完整的 record 增量**——含 update 后的新值、delete 标记、CDC block [apache-hudi__tech-specs-1point0 §Log Format]：

| Block 类型 | Id | 内容 |
|---|---|---|
| Command Block | 1 | 命令 reader |
| Delete Block | 2 | 删除标记 |
| Corrupted Block | 3 | 损坏（仅读时生成）|
| Avro Block | 4 | Avro 序列化的 record |
| HFile Block | 5 | HFile 格式 record |
| Parquet Block | 6 | Parquet 格式 record |
| CDC Block | 7 | before/after image |

这让 Hudi 的 MOR 不仅是删除模型，而是**完整的增量更新模型**——base + log 合并后是最新状态。代价是 compaction 复杂，但流式场景的灵活性最高。

#### 3.3 Equality Delete 仍存在的理由

DV 是 position-based，必须知道删除位置。流式 CDC 场景下，"删除 id=5 这条"只知道值不知位置——必须用 equality delete（按值匹配）。

Iceberg v3 没废弃 equality delete，但 Row Lineage 不覆盖 equality delete 更新 [iceberg-spec §Row Lineage]：

> Row lineage does not track lineage for rows updated via Equality Deletes, because engines using equality deletes avoid reading existing data before writing changes and can't provide the original row ID for the new rows.

工程实践：高频 CDC 用 equality delete，定期 compaction 把 equality delete 物化成 DV 或重写数据文件。

### 4. 元数据布局对比

五大格式的元数据布局差异决定了"百万文件级表"的规划性能。

| 格式 | 表元数据 | 快照清单 | 数据清单 | 列级统计位置 |
|---|---|---|---|---|
| **Iceberg** | metadata.json（每 commit 重写）| manifest list（Avro）| manifest（Avro，按 spec 分）| manifest 内嵌 |
| **Delta** | _delta_log/NNN.json + checkpoint Parquet | 直接在 commit log 的 add/remove action | 文件直接在 log | Per-file stats 在 log，stats 文件可选 |
| **Paimon** | snapshot JSON（连续编号）| manifest list（Avro）| manifest（Avro，data + index 分）| SimpleStats 嵌入 manifest |
| **Hudi 1.0** | .hoodie timeline（LSM tree）| FileGroup + FileSlice 概念 | base file + log file | metadata 表的 column_stats partition |
| **Lance** | manifest（protobuf，per version）| manifest 内 Fragments[] | fragment 内 DataFile(s) | 索引（first-class）+ 文件 footer |

来源：[iceberg-spec §Table Metadata / §Manifests]、[delta-io__protocol §Delta Log Entries / §Checkpoints]、[apache-paimon__spec-snapshot / §spec-manifest]、[apache-hudi__tech-specs-1point0 §Timeline / §Metadata]、[lancedb__format-table §Manifest / §Fragments]。

#### 4.1 三层 vs 两层

- **Iceberg / Paimon**：三层（metadata → manifest list → manifest → data file）。manifest list 的分区摘要让扫描时跳过整个 manifest——O(1) 远程调用规划扫描。
- **Delta**：两层（_delta_log + checkpoint → 直接列文件 add/remove）。简单但大表的 commit log 膨胀快，checkpoint 是必需。
- **Hudi**：FileGroup / FileSlice 是逻辑概念，物理上是 base + log + timeline。timeline 是 LSM tree，append 多时需要 archival。
- **Lance**：两层（manifest → fragment → data file）。manifest 内嵌 fragments + indices，无独立 manifest list 层。

#### 4.2 commit 协议

| 格式 | commit 机制 |
|---|---|
| Iceberg | Catalog CAS（HMS / REST / 对象存储 conditional PUT）|
| Delta | _delta_log 文件名竞争（version NNN.json，谁先写谁赢）+ catalog-managed 时由 catalog 串行化 |
| Paimon | snapshot 文件连续编号，写下一个 snapshot 文件成功即 commit |
| Hudi | timeline LSM tree + table service 独占锁 |
| Lance | Directory Catalog 用对象存储 conditional PUT；REST Catalog 由外部串行化 |

来源：[iceberg-spec §File System Tables / §Metastore Tables]、[delta-io__protocol §Commit Protocol / §Catalog-managed tables]、[apache-paimon__spec-snapshot]、[apache-hudi__tech-specs-1point0 §Writer Expectations]、[lancedb__format-overview §Catalog Specs]。

### 5. 索引地位对比

| 格式 | 索引位置 | 已落地索引类型 | 增量维护 |
|---|---|---|---|
| **Iceberg** | Puffin blob（表 metadata 引用）| DV（v3）/ theta sketch NDV / bloom（社区推进）/ 向量（社区推进）| 重写 blob |
| **Delta** | 表 features + Liquid Clustering / Z-Order | clustered table / deletionVector / variant shredding | 重写 clustered files |
| **Hudi** | .hoodie/metadata 内（HFile 格式）| record index / bloom / secondary / expression / partition stats | HFile 增量更新 |
| **Paimon** | table index + file index 双层 | Primary Key index / partition / bucket / 自定义 | 双层独立演化 |
| **Lance** | first-class（manifest 持有引用）| Scalar / Vector / FTS / System | rebuild_zones 增量 |

来源：[puffin-spec §Blob types]、[delta-io__protocol §Table Features / §Clustered Table]、[apache-hudi__tech-specs-1point0 §Indexes]、[apache-paimon__spec-manifest §Index Manifest]、[lancedb__format-overview §Index Formats]。

#### 5.1 索引一等公民 vs 侧车容器

- **Lance**：索引是 manifest 一等公民，事务化协调，独立版本。
- **Hudi**：索引在 metadata 表内（HFile），也是表级一等公民。
- **Iceberg**：Puffin blob 是"侧车容器"，DV 已落地，其他索引类型（bloom / 向量）仍是社区推进。
- **Delta / Paimon**：介于两者之间——Delta 的 clustered table / Paimon 的 table index 是表级特性，但向量索引不在 spec 内。

#### 5.2 向量索引的归属之争

向量索引（HNSW / IVF-PQ / DiskANN）在湖表格式里的归属是 2025-2026 的热点争论：

| 路径 | 代表 | 状态（2026-Q2） |
|---|---|---|
| Puffin blob（侧车）| Iceberg 社区推进 | spec 未纳入，XTable / lakehouse-wiki 范式 A 落点 |
| first-class 表对象 | Lance | 已落地，VectorIndex 是 manifest 一等公民 |
| 独立向量 DB | Milvus / pgvector / Pinecone | 生产成熟，与湖表通过 ETL 同步 |

来源：[lakehouse-wiki__lake-plus-vector]。Module 12 会展开"湖 + 向量三范式"详谈。

### 6. 演化语义对比

| 演化类型 | Iceberg | Delta | Paimon | Hudi | Lance |
|---|---|---|---|---|---|
| Add column | field-id，0 重写 | column mapping | field-id | field-id | data evolution（零拷贝挂 data file）|
| Drop column | metadata 标记 | metadata 标记 | metadata 标记 | metadata 标记 | field id 改 -2 tombstone |
| Rename column | 改名不改 id | column mapping id/name | 改名 | 改名 | 改名 |
| Widen type | 有限 promotion | 有限 promotion | 有限 promotion | 有限 promotion | 有限 promotion |
| Partition evolution | 隐藏分区 + 多 spec 共存 | Hive-style（不演化）| 隐藏分区 + 多 spec | Hive-style（部分）| 无分区概念（fragment 替代）|
| Schema branches | 共享（不能分支独立演化）| 共享 | 共享 | 共享 | 共享 |

来源：[iceberg-spec §Schema Evolution / §Partition Evolution]、[delta-io__protocol §Column Mapping]、[apache-paimon__spec-schema]、[apache-hudi__schema-evolution]、[lancedb__format-table §Data Evolution]。

Lance 的 **data evolution**（零拷贝挂新 data file）是独有的——其他格式加列后旧行读 null 或 default，Lance 可以渐进回填而不重写。这是 ML 特征工程的关键差异点。

### 7. 选型决策树

```
                           ┌─ 业务主线是？ ─┐
                           │              │
              ┌────────────┘              └────────────┐
              ▼                                         ▼
       BI / SQL 主线                            ML / 向量 / 多模主线
              │                                         │
              │                                         │
       ┌──────┴──────┐                                  ▼
       │             │                            Lance（首选）
   Databricks    非 Databricks                         │
   生态为主      生态                                     │
       │             │                                     │
       ▼             ▼                                     ▼
    Delta       ┌─────┴──────┐                    跨引擎 BI 兼容？
                │            │                          │
            跨引擎       Flink 主线                     │
            重要           为主                          │
                │            │                     ┌────┴────┐
                ▼            ▼                     ▼         ▼
             Iceberg    Paimon / Hudi         是          否
                                                              │
                                                              ▼
                                                       Lance +
                                                       Iceberg 共存
                                                       （Arrow 流转）

    流式 CDC 主线 → Hudi MOR / Paimon / Iceberg v3 MOR
    （按引擎生态选，Iceberg 跨引擎最广，Hudi 流式最成熟，Paimon Flink 原生）
```

#### 7.1 三主线决策

| 主线 | 首选 | 次选 | 不要选 |
|---|---|---|---|
| **BI 主线**（Spark + Trino + Snowflake 跨引擎）| Iceberg v3 | Delta（Databricks 内） / Paimon | Hudi（COW 也可，但跨引擎弱）|
| **流式主线**（Flink + CDC + 实时仪表盘）| Paimon / Hudi MOR | Iceberg v3 MOR + DV | Delta（流式支持弱于 Paimon/Hudi）|
| **多模主线**（向量检索 + RAG + ML 训练）| Lance | Iceberg v3 + 独立向量 DB | Hudi / Paimon（向量索引不成熟）|

#### 7.2 决策因子

1. **引擎生态**：团队主力引擎是 Spark / Flink / Trino / DuckDB 中的哪个？格式与引擎的兼容度优先于格式本身的"理论最优"。
2. **更新频率**：批 ETL（小时级）/ 流式（分钟级）/ 极高频（秒级）决定 COW vs MOR 选择。
3. **跨引擎需求**：要被 Spark + Trino + Flink 同时读写吗？是 → Iceberg / Delta；否 → 可考虑 Paimon / Lance / Hudi。
4. **Catalog 成熟度**：HMS / REST / Glue / Unity / Polaris 选哪个？格式与 catalog 的兼容性。
5. **AI 负载比重**：>30% 是 ML / 向量场景吗？是 → 必须考虑 Lance 或 Iceberg + 独立向量 DB；否 → BI 主线为主。

### 8. 共存策略

现实里多格式共存是常态：

- **Iceberg + Lance**：BI 主线 Iceberg，ML 主线 Lance，通过 Arrow IPC 流转。Lance 可读 Iceberg metadata（部分实现），但数据流转仍要重写。
- **Delta + Iceberg（UniForm）**：Delta 写入时自动生成 Iceberg metadata，Iceberg 引擎可读 [delta-io__uniform]。这是 Databricks 生态与开源生态的桥梁。
- **Paimon + Iceberg**：Paimon 的 Iceberg Metadata 兼容特性，让 Paimon 表可被 Iceberg 引擎读 [apache-paimon__spec-overview §Migration §Iceberg Metadata]。
- **Hudi + 其他**：Hudi 1.0 的 timeline 与其他格式不互通，跨格式流转要靠重写或 Flink CDC。

来源：[delta-io__uniform]、[apache-paimon__spec-overview]。

### 9. XTable / 跨格式转换

Apache XTable（原 OneTable）是 2023 起的跨格式互操作项目，目标是用一份物理数据生成 Delta / Hudi / Iceberg 三套元数据，让三种格式的引擎都能读。截至 2026-Q2 仍在校验阶段，生产采用有限。本模块不展开，留到 Module 11 Catalog 层详述。

## 陷阱与边界（约 450 字）

1. **没有"统一最优"的格式**。看到任何"X 格式比 Y 格式好 N 倍"的论断都要警惕——这种比较通常基于某个特定 workload（如纯 scan 或纯随机读），不是你的真实业务。选型必须基于自己的查询模式做 PoC，不要相信 vendor benchmark。

2. **COW 不是落后**。MOR 在高频更新场景胜出，但 COW 在读多写少的批 ETL 里仍是最优——读放大 1.0，无合并代价。看到 MOR 就觉得"更先进"是常见误区。

3. **DV 不是免费午餐**。DV 让 MOR 读放大可控，但 writer 要承担合并代价——每 data file 至多 1 个 DV 意味着每次 commit 都要读出旧 DV 合并新位置。高频小批量删除场景，DV 写入会变热点。

4. **跨格式互操作不完美**。UniForm / Paimon Iceberg metadata / XTable 都是"单向读"——A 格式生成 B 格式 metadata 让 B 引擎读，但反向写回不保证一致。生产环境跨格式流转要明确"谁是 source of truth"。

5. **Hudi 1.0 与 0.x 不兼容**。Hudi 1.0 重写了 timeline（LSM tree）和 metadata 表结构，0.x 表升级到 1.0 需要 migration。生产环境升级前必须做兼容性测试 [apache-hudi__tech-specs-1point0]。

6. **Iceberg v3 的引擎支持参差**。spec 2025-06 定型，但引擎支持滞后——Spark 4.0+ 最完整，Trino / Flink / DuckDB 仍在追赶。生产采用 v3 前必须确认所有 reader 都升级到支持 v3 的版本 [lakehouse-wiki__iceberg §Mechanism 6]。

7. **Lance 不适合所有场景**。Lance 在 ML / 向量场景胜出，但纯 SQL scan 场景 Parquet 仍是最优；Lance 的生态工具成熟度不如 Parquet / Iceberg，BI 主线别为了"用 Lance"而上 Lance。

8. **Paimon 的 Flink 绑定**。Paimon 在 Flink 主线最成熟，但跨引擎（Spark / Trino）支持不如 Iceberg。如果团队主力不是 Flink，选 Paimon 要慎重。

9. **Catalog 选择比格式选择更长期**。格式可以共存（多份 metadata），但 catalog 是单一治理点——选了 Unity 就难换 Polaris。Catalog 选型要看 5 年，格式选型看 3 年。

10. **业务主线会变**。今天的 BI 主线明天可能加上 ML，今天的流式主线明天可能加上向量检索。选型要预留演化空间——Iceberg + 独立向量 DB / Lance 共存路径，比单押一个格式更稳健。

## 参考文献（约 200 字）

本地一级来源：

- [delta-io__protocol](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/delta/delta-io__protocol.md) §Overview / §Delta Table Specification / §File Types / §Actions / §Deletion Vectors / §Table Features / §Column Mapping / §Clustered Table / §Iceberg Compatibility
- [delta-io__uniform](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/delta/delta-io__uniform.html)
- [apache-hudi__tech-specs-1point0](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__tech-specs-1point0.html) §Overview / §Storage Layout / §Timeline / §Table Types / §Data Files / §Log Format / §Indexes
- [apache-hudi__table-types](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__table-types.html) §Copy On Write / §Merge On Read / §Comparison
- [apache-hudi__timeline](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__timeline.html)
- [apache-hudi__file-layouts](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/hudi/apache-hudi__file-layouts.html)
- [apache-paimon__spec-overview](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-overview.html)
- [apache-paimon__spec-snapshot](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-snapshot.html)
- [apache-paimon__spec-manifest](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-manifest.html)
- [apache-paimon__spec-file-format](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/paimon/apache-paimon__spec-file-format.html)
- [iceberg-spec](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__spec-source.md) §Deletion Vectors / §Position Delete Files / §Equality Delete Files / §Table Metadata
- [puffin-spec](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__puffin-spec-source.md)
- [lancedb__format-overview](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-overview.html)
- [lancedb__format-table](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/lance/lancedb__format-table.html) §Deletion Files / §Data Evolution
- [lakehouse-wiki__iceberg](file:///mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__iceberg.md) §Pitfalls / §TBLPROPERTIES
