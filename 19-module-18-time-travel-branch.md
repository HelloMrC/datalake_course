# Module 18 · Time-travel + Branch 工作流

> Part VII · AI/ML 负载与业务流 · 第 4 模块
> 与上下游契约：上承 M5（湖表抽象）/M6（Iceberg v3）/M11（Catalog）/M17（业务流），下接 M19（生产化维护）。本模块回答"如何把版本管理从代码世界搬到数据世界"。

## 开篇 Why

数据工程师对 Git 的工作流耳熟能详——`branch` 隔离实验、`tag` 打标发布、`merge` 合并改动、`checkout` 回归历史状态。但数据世界长期缺失这套能力：Hive 时代的"表"等于"目录 + HMS 记录"，rename 即 commit、listing 即 snapshot，没有 lineage、没有分支、没有 tag，ETL 跑挂只能从冷备份恢复（RTO 小时级），新模型实验只能 copy 整张表浪费空间，审计只能拼 timestamp 找 snapshot。

Iceberg v2+ 在协议层引入了 **Snapshot References**（branch / tag），让一张表拥有自己的"Git 语义"。但 Iceberg 的 branch 是**单表内**的——分支只在该表的 snapshot 祖先树内分叉。Nessie 在 Catalog 层做了更高阶的抽象：跨表的 **Merkle 提交图**，让"5 张表的原子改动"成为一次 commit。两者并不互斥：Iceberg branch 是 spec 层能力，Nessie 是 Catalog 实现且兼容 Iceberg REST。

本模块拆解四块内容：(1) Iceberg time-travel 的物理基础（snapshot-id / timestamp / ancestry tree）；(2) Iceberg branch / tag 的协议字段、生命周期、与 schema 选择规则；(3) WAP（Write-Audit-Publish）audit-branch 工作流与 row lineage 的协同；(4) Nessie 的 Git-like 跨表工作流与 GC 协同陷阱。

## 主体 How

### 1. Time-travel 的物理基础：Snapshot 祖先树

Iceberg 的每一次写操作（append / rewrite / overwrite / delete）都会产生一个新 **Snapshot**，每个 Snapshot 携带 `parent_id` 字段指向前一个 Snapshot，从而形成一棵祖先树。`metadata.json` 中的 `current-snapshot-id` 是 main 分支的 HEAD，其他 branch / tag 则通过 `refs` map 各自指向自己树内的某个 snapshot [`iceberg-spec §Snapshot References`]。

```mermaid
graph BT
    S0([Snapshot 100<br/>parent=null<br/>initial]) --> S1
    S1([Snapshot 101<br/>parent=100<br/>append]) --> S2
    S2([Snapshot 102<br/>parent=101<br/>append]) --> S3
    S3([Snapshot 103<br/>parent=102<br/>compact]) --> S4
    S4([Snapshot 104<br/>parent=103<br/>append<br/>=main HEAD])

    S2 -. branch feature-xyz .-> B1([Snapshot 105<br/>parent=102<br/>experimental])
    S3 -. tag release-2024-Q4 .-> T1((tag<br/>snapshot=103))

    classDef main fill:#ddf,stroke:#33a
    classDef branch fill:#dfd,stroke:#3a3
    classDef tag fill:#fdd,stroke:#a33
    class S0,S1,S2,S3,S4 main
    class B1 branch
    class T1 tag
```

读取时指定 snapshot 有两种方式 [`lakehouse-wiki__iceberg.md` §Code Examples]：

```sql
-- 按 snapshot-id
SELECT * FROM events VERSION AS OF 1234567890;

-- 按 timestamp（engine 找到 timestamp 对应的 snapshot）
SELECT * FROM events TIMESTAMP AS OF '2024-12-01 00:00:00';

-- 增量读两个 snapshot 之间
SELECT * FROM db.events.incremental_changes(
  start_snapshot => 100,
  end_snapshot   => 200
);
```

`TIMESTAMP AS OF` 的实现：engine 在 `metadata.json` 的 snapshot 列表中按 `timestamp-ms` 字段做二分定位。spec 提醒 [`iceberg-spec §Snapshot Log`]：timestamp 与 snapshot-id 不是严格一一对应，`current-snapshot-id` 可被人为改写指向任意 snapshot（含非主线祖先），因此"按 timestamp 取 snapshot"返回的可能是某个 branch 上的 snapshot 而非 main 上的，业务校验时需要显式带 `snapshot-id` 而非只带 timestamp。

#### 1.1 不变量：append-only + 不可改写

Time-travel 能"免费"成立的前提是 **写入不修改历史**：

- 新数据文件、新 manifest、新 manifest list、新 metadata.json 都是 **idempotent append**（同名 key 已存在则不报错）
- commit 的唯一 mutator 是 Catalog 指针的 CAS（Compare-And-Swap），把 `table → metadata.json` 从 `v<N>` 切换到 `v<N+1>`
- 失败的写入产生孤儿文件，由 `expire_snapshots` + `remove_orphan_files` 兜底

这意味着：snapshot 100 一旦写入，它指向的 data file / manifest 路径永远不变。这是 time-travel、reproducible training、regression test 的物理基础。也是为什么"直接手改 Parquet 文件"会破坏 time-travel——它绕过了 metadata 链。

#### 1.2 Snapshot 字段（v3 含 row-lineage）

[`iceberg-spec §Snapshots`] 一个 snapshot 的核心字段：

| Field | Type | Description |
|---|---|---|
| `snapshot-id` | long | 全局唯一（writer 用随机正 long，需检测冲突） |
| `parent-id` | long | 父 snapshot；初始 snapshot 为 null |
| `sequence-number` | long | 单调递增的提交序号；v2+ 用于 OCC 冲突裁决 |
| `timestamp-ms` | long | commit 时间戳 |
| `manifest-list` | string | 指向 manifest list 的 URI |
| `summary` | map | 操作类型（append/overwrite/delete）、added-data-files 等 |
| `schema-id` | int | 该 snapshot 写入时的 schema 版本 |
| `[v3] first-row-id` | long | Row lineage 起始 row_id |
| `[v3] added-rows` | long | 本 snapshot 新增的行数 |
| `[v3] added-dvs` | long | 本 snapshot 新增的 DV 行数 |
| `[v3] key-id` | string | v3 Encryption Keys 引用的表级 DEK |

`first-row-id` 的继承链是 v3 row lineage 的核心：`table.next-row-id` → `snapshot.first-row-id` → `manifest_list.first_row_id` → `data_file.first_row_id` → `row._row_id`。整条链路让"任意一行在全表生命周期内的稳定标识"成为可能——这对 ML 训练样本追溯、RAG 评估的"用上周语料回答今天问题"至关重要 [`diagrams/iceberg-v3-structure-doc.md` §3]。

### 2. Branch / Tag 协议字段与生命周期

[`iceberg-spec §Snapshot References`] `metadata.json` 中的 `refs` map 维护所有 branch / tag：

```
"refs": {
  "main":          { "snapshot-id": 104, "type": "branch",
                     "min-snapshots-to-keep": 100, "max-snapshot-age-ms": "2592000000" },
  "feature-xyz":   { "snapshot-id": 105, "type": "branch",
                     "max-ref-age-ms": "604800000" },
  "release-2024-Q4":{ "snapshot-id": 103, "type": "tag" }
}
```

字段语义 [`iceberg-spec §Snapshot Reference fields`]：

| Field | 适用 type | 作用 |
|---|---|---|
| `snapshot-id` | branch / tag | 引用的 snapshot |
| `type` | 都需 | `branch` 或 `tag` |
| `min-snapshots-to-keep` | branch only | 该 branch 至少保留多少 snapshot；默认 `history.expire.min-snapshots-to-keep` |
| `max-snapshot-age-ms` | branch only | 该 branch 内单个 snapshot 最大年龄；默认 `history.expire.max-snapshot-age-ms` |
| `max-ref-age-ms` | branch / tag（除 main） | 引用本身的最大年龄；到期后 ref 被删除（snapshot 是否删除取决于是否被其他 ref 引用） |

关键不变量：
- **`main` branch 永不 expire**（spec 显式规定）
- branch 是 mutable ref（commit 新 snapshot 时 HEAD 移动），tag 是 immutable ref（指向固定 snapshot）
- branch 与 tag 都不创建 data file 副本——只是 metadata 层的"指针引用"，零拷贝

#### 2.1 Schema 选择规则（branch 用表 schema，tag 用 snapshot schema）

[`docs/iceberg/apache-iceberg__branching.html` §Schema selection] 一条容易踩坑的规则：

| 操作 | 使用的 schema | 含义 |
|---|---|---|
| 写入 branch | **表的当前 schema**（`current-schema-id`） | 即使 branch HEAD 是旧 snapshot，写入仍按最新 schema 校验 |
| 读取 branch | branch HEAD snapshot 的 schema | 看到该 branch 写入时的 schema |
| 读取 tag | tag 指向 snapshot 的 schema | 锁定历史 schema |

实例（来自官方文档）：

```sql
CREATE TABLE db.table (id bigint, data string, col float);
INSERT INTO db.table VALUES (1,'a',1.0),(2,'b',2.0),(3,'c',3.0);

-- 在当前 HEAD 创建 branch
ALTER TABLE db.table CREATE BRANCH test_branch;
SELECT * FROM db.table.branch_test_branch;  -- 3 行

-- 改表 schema：删 col 列
ALTER TABLE db.table DROP COLUMN col;

-- 读取 main：3 列变 2 列
SELECT * FROM db.table;  -- id, data
-- 读取 branch_test_branch：仍按 branch HEAD 的 schema 显示 3 列
SELECT * FROM db.table.branch_test_branch;  -- id, data, col

-- 但若往 test_branch 写：用最新表 schema（2 列）
INSERT INTO db.table.branch_test_branch VALUES (4,'d');  -- OK
INSERT INTO db.table.branch_test_branch VALUES (5,'e',5.0);  -- 报错：col 已删除
```

这条规则的意义：**branch 是"未来"的（写入按新 schema 校验），tag 是"过去"的（读取锁定历史 schema）**。如果业务需要"用上周的 schema 写数据"，应该用 tag 而非 branch。

#### 2.2 Branch / Tag DDL

[`docs/iceberg/apache-iceberg__branching.html` §Usage] + [`lakehouse-wiki__iceberg.md` §Code Examples]：

```sql
-- 创建 tag，指向 snapshot 1234，永久保留
ALTER TABLE events CREATE TAG `release-2024-12-01` AS OF VERSION 1234;

-- 创建 tag 保留 6 个月
ALTER TABLE prod.db.table CREATE TAG `EOM-01` AS OF VERSION 30 RETAIN 180 DAYS;

-- 创建 branch，从 snapshot 3 起，保留 7 天且至少 2 个 snapshot
ALTER TABLE prod.db.table CREATE BRANCH `test-branch` RETAIN 7 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS;

-- 创建 branch 从当前 HEAD
ALTER TABLE events CREATE BRANCH `feature-xyz` AS OF VERSION 1234;

-- fast-forward：把 main 推到 feature-xyz 的 HEAD
CALL system.fast_forward('db.events', 'main', 'feature-xyz');

-- 删除 branch / tag
ALTER TABLE events DROP BRANCH `feature-xyz`;
ALTER TABLE events DROP TAG `release-2024-12-01`;
```

`fast_forward` 是 Iceberg branch 合并的**唯一原生方式**——它把目标 branch 的 HEAD 指针移到源 branch 的 HEAD，不做"差异合并"（数据不像代码可以文本 merge）。如果两个 branch 都对同一 partition 写了不同 data file，fast_forward 后 main HEAD 同时持有两批 data file；冲突由 OCC 在 commit 阶段裁决（同一 snapshot-id 不能被两次 CAS 成功）。

### 3. WAP（Write-Audit-Publish）工作流

WAP 是 Iceberg branch 最经典的工程模式：**先写、再审计、最后发布**，全程在同表内完成，无需 ETL 双写。

[`docs/iceberg/apache-iceberg__branching.html` §Audit Branch]：

```sql
-- 1. 启用 WAP
ALTER TABLE db.table SET TBLPROPERTIES ('write.wap.enabled' = 'true');

-- 2. 从 snapshot 3 创建 audit-branch，保留 7 天
ALTER TABLE db.table CREATE BRANCH `audit-branch` AS OF VERSION 3 RETAIN 7 DAYS;

-- 3. 设置 spark.wap.branch 把后续写入路由到 audit-branch
SET spark.wap.branch = audit-branch;
INSERT INTO prod.db.table VALUES (3, 'c');  -- 实际写入 audit-branch，main 不变

-- 4. 在 audit-branch 上做数据质量校验
CALL system.validate_data_quality('db.table.branch_audit-branch');

-- 5a. 通过：fast-forward main 到 audit-branch HEAD
CALL catalog_name.system.fast_forward('prod.db.table', 'main', 'audit-branch');

-- 5b. 失败：什么都不做，audit-branch 7 天后自动 expire
```

WAP 的价值：
- **零数据搬运**：写入直接落到 audit-branch 的 data file，publish 只是改 main 指针
- **隔离性**：审计期间 main 仍可正常服务查询，不受污染
- **可回滚**：审计失败直接放任 branch 过期，无副作用

#### 3.1 与 Row Lineage 的协同（v3+）

v3 的 row lineage 让 WAP 进阶为"行级 lineage 可追溯"：每个 audit-branch 写入的 data file 携带 `first_row_id`，commit 时从 `table.next-row-id` 切片分配。fast-forward 后这些 row_id 在 main 中保持稳定，可以追溯到原 audit-branch 的写入事件。

[`iceberg-spec §Row Lineage`]：升级到 row lineage 后，"不同 branch 的 data file 拿到 disjoint 的 row_id 区间"——即使 fast-forward 把多个 branch 合并到 main，row_id 也不会冲突。这是 v3 对 WAP 工作流的关键加成：之前 row-level trace 必须依赖 file_path + row_position，跨 branch 后 row_position 可能错位；v3 用稳定 row_id 解决了这点。

### 4. Nessie 的 Git-like 跨表工作流

Iceberg branch 是**单表内**的。Nessie 把分支抽象到 Catalog 层，让分支跨多张表，并引入真正的"commit graph"。

#### 4.1 Merkle 提交图

[`lakehouse-wiki__nessie.md` §2] Nessie 的核心数据结构是 **Merkle Tree**：每个 commit 携带 `parent` 指针和 `operations`（对哪些 Content Key 做了什么改动），多个 commit 形成有向无环图。Branch / Tag 是指向某个 commit 的 reference。

```
Commit C  (parent=B, op=[add_table(a)])      ← main HEAD
Commit B  (parent=A, op=[update_metadata(b)])
Commit A  (root)

Commit D  (parent=B, op=[update_table(a)])  ← feature-xyz HEAD
```

切换 branch 是 O(1) 的指针操作，不像 Iceberg branch 还需要 engine 加载对应 snapshot 的 metadata。Nessie 的 branch 是 Catalog 层概念，独立于 Iceberg 的表内 branch——可以理解为"Nessie branch = 一组表的 metadata.json 指针的集合"。

#### 4.2 跨表原子提交

[`lakehouse-wiki__nessie.md` §Mechanism 2] Nessie 的核心差异化能力：

```sql
-- 一次事务涉及 3 张表
BEGIN TRANSACTION;
INSERT INTO orders ...;
UPDATE inventory ...;
DELETE FROM sessions WHERE ...;
COMMIT;
-- → Nessie 产生 1 个 commit 涉及 3 张表
```

读者要么看到全部改动，要么全看不到。**严格边界**：
- ✅ 通过 Nessie Catalog 写入（Spark/Flink 用 Nessie catalog、nessie-cli、Iceberg Nessie client）属于事务
- ❌ 绕过 Nessie 直接写 S3（`save("s3://...")` 或用非 Nessie catalog）**不参与** Nessie commit
- ❌ 多引擎混用（Trino 用 Nessie、Spark 用 Hive 同时写同表），Nessie 只看到 Trino 那半

生产铁律：**所有写入必须走 Nessie Catalog**，否则跨表原子性消失、提交图与实际存储状态脱节。

#### 4.3 Iceberg 单表 branch vs Nessie 跨表 commit

[`lakehouse-wiki__nessie.md` §3]：

| 维度 | Iceberg branch | Nessie 跨表 commit |
|---|---|---|
| 粒度 | 单表内 snapshot 祖先树 | Catalog 层 Merkle 提交图 |
| 典型场景 | 单表 WAP、单表历史分支 | 长期 ETL 分支、跨表 WAP |
| 合并语义 | fast-forward 指针移动 | merge / cherry-pick（含冲突裁决） |
| 跨表原子 | 不支持（单表 OCC） | 原生支持 |
| 实现复杂度 | spec 层，所有 Iceberg 实现都支持 | 需部署 Nessie Server |
| 读端语义 | 按 branch / snapshot-id 切换视图 | 按 branch / commit-id 切换视图 |

选型建议：**长期分支 + 跨表一致性累积**选 Nessie；**单次应用级原子多表**（如下单扣库存 + 写订单）用 Iceberg REST multi-table commit 更轻量。

#### 4.4 GC 与 expire_snapshots 的协同陷阱

[`lakehouse-wiki__nessie.md` §Mechanism 4] 这是 Nessie 生产事故的**头号来源**：

```
失败模式：Nessie GC 与 Iceberg expire_snapshots 各自独立跑
  Iceberg expire_snapshots 清掉 snapshot X
  → 但 snapshot X 被 Nessie branch / tag 引用
  → Nessie 查询报 "snapshot not found"，写入中断

正确做法：让 Nessie GC 成为唯一清理者
  1. nessie-gc mark：遍历所有 named reference，收集 live-contents-set
  2. nessie-gc sweep：清理 live-set 之外的文件
  3. 不再独立运行 Iceberg expire_snapshots
     （GC 已实现 snapshot 过期语义）
```

根因：Nessie 的 reference 视角与 Iceberg 的 snapshot 视角不一致。Iceberg `expire_snapshots` 只看本表 snapshot 的年龄与数量；Nessie GC 看 Catalog 全局 reference。在 Nessie 栈下必须让 Nessie GC 独占清理路径。

### 5. 工作流对比与决策

| 工作流 | Iceberg 单表 branch | Iceberg tag | Nessie branch | Nessie tag |
|---|---|---|---|---|
| 单表 WAP | ✅ | ❌（tag 不可写） | ✅ | ❌ |
| 跨表 WAP | ❌ | ❌ | ✅ | ❌ |
| 历史审计 | ✅（time-travel） | ✅（推荐） | ✅ | ✅ |
| A/B 实验数据 | ✅ | ❌ | ✅（更适合） | ❌ |
| 回归测试（用上周语料） | ✅（VERSION AS OF） | ✅（推荐） | ✅ | ✅ |
| 发布版本锁定 | ❌ | ✅ | ❌ | ✅ |
| 长期分支（数周-数月） | ⚠️（metadata 膨胀） | ✅ | ✅ | ✅ |

#### 5.1 RAG 评估：用上周语料回答今天的问题

一个典型的 RAG 回归测试工作流（结合 Module 16 / 17）：

```python
# 1. 在 LanceDB / Iceberg+Puffin 中，每个 release 打 tag
ALTER TABLE rag_corpus CREATE TAG `release-2026-06-15` AS OF VERSION 12345;

# 2. 评估时按 tag 加载历史语料
spark.conf.set("spark.sql.catalog.iceberg.tag", "release-2026-06-15")
corpus_df = spark.table("iceberg.rag_corpus")  # 看到 6-15 时的语料

# 3. 用历史语料 + 当前查询问题跑 retrieval
rag_eval = RagEvaluator(corpus=corpus_df, queries=today_queries)
results = rag_eval.run()
# 4. 对比今天 main 上的 retrieval 结果
today_results = rag_eval.run_on_current()

# 5. 对比 metrics：recall@k、nDCG、answer faithfulness
diff = compare(results, today_results)
```

tag 的不可变性保证：6-15 时的语料永远可复现，即使 main 上已更新了 100 次。这是论文级可复现实验的标准做法。

#### 5.2 dev / test / prod 隔离

Nessie 的典型分支拓扑：

```
main           ← prod，只通过 PR 合入
├── test       ← 集成测试，每周从 main rebase
│   ├── feature/A
│   └── feature/B
└── dev        ← 个人开发，临时
    ├── alice/exp-1
    └── bob/exp-2
```

每条分支是 Catalog 层的独立视图，写入落到独立 data file，main 不受污染。合并走 `MERGE BRANCH feature/A INTO test`。冲突时 Nessie 默认拒绝合并，由业务定义规则（force / cherry-pick / 人工 diff）。

### 6. 与 expire_snapshots / 维护的协同

Branch / tag 大幅改写了 `expire_snapshots` 的行为 [`iceberg-spec §Snapshot Expiration`]：

1. 收集每个 branch / tag 引用的 snapshot → retained set
2. 对每个 branch，沿 `parent_id` 回溯祖先，加入 retained set，直到：
   - 已到 lineage 根
   - snapshot 已超过 `max-snapshot-age-ms`
   - 已保留 `min-snapshots-to-keep` 个
3. 不在 retained set 的 snapshot 被删除（其 data file / manifest 由 orphan cleanup 兜底）

关键陷阱：
- **tag 永不过期但 tag 指向的 snapshot 可能被 branch 的 expire 删掉** → spec 通过 step 1 把 tag 引用的 snapshot 加入 retained set 防止这点
- **branch 数量爆炸** → `max-ref-age-ms` 是兜底，过期 ref 自动删除；不设上限则 metadata.json 的 refs map 无界增长
- **跨 branch 共享 data file** → expire 不能简单按"该 branch 不再引用"删 data file，必须看全表所有 ref；这也是为什么 `expire_snapshots` 是表级 procedure 而非 branch 级

## 陷阱与边界

- **TIMESTAMP AS OF 的歧义**：`current-snapshot-id` 可被人为指向任意 snapshot，timestamp → snapshot 映射可能命中非 main branch 的 snapshot；审计场景必须用 `VERSION AS OF <snapshot-id>`
- **branch 不是 git branch**：Iceberg branch 不支持差异合并，只有 fast-forward；两个 branch 同时写同表 main 时 OCC 频繁冲突，应用 partition 隔离或迁去 Paimon changelog 模式
- **schema 跨 branch 不一致**：branch 写入用表最新 schema，读取用 HEAD schema——这条规则会让"在老 branch 上写新列"成功，但读老 branch 看不到新列；E TL 失败常见根因
- **branch 长期不合并**：与 main 偏离越远，metadata.json 中的 snapshot 历史越深，scan planning 越慢；建议 branch max-ref-age-ms 不超过 30 天
- **tag 用作长期保留**：tag 永久保留 snapshot，但 data file 仍可能被独立 `remove_orphan_files` 误删——必须在 `remove_orphan_files` 前 `--dry-run` 确认
- **Nessie + Iceberg expire 同时跑**：Nessie 栈头号事故，必须让 Nessie GC 独占清理
- **跨表原子性边界**：只对"走 Nessie Catalog 的写入"生效；绕过 Nessie 直写 S3 不参与事务，且会让提交图与存储状态脱节
- **RocksDB Version Store 生产事故**：单点故障，生产必须用 Postgres + Multi-AZ 或 DynamoDB
- **row lineage 与 branch 协同的边界**（v3）：spec §542 明确"data file 在多 branch 间共享时，writer 可能复用另一 branch 的 `first_row_id`，也可能重新分配"——这意味着跨 branch 的 row_id 在某些实现下并非绝对唯一，做 RAG 评估追溯时要依赖 `(snapshot-id, first-row-id)` 组合而非裸 row_id
- **fast_forward 后的 dangling branch**：合并后未删除的旧 branch 持续累积 snapshot，metadata.json 膨胀；合并后立即 `DROP BRANCH`
- **MERGE 语义**：Nessie `MERGE` 在冲突时默认拒绝；不定义冲突策略的团队会卡在无数次 merge 失败上

## 参考文献

- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/iceberg/apache-iceberg__spec-source.md` §Snapshot References §Snapshot Expiration §Snapshots §Row Lineage §Assignment of Snapshot IDs [iceberg-spec]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__branching.html` §Overview §Use Cases §Historical Tags §Audit Branch §Schema selection with branches and tags [iceberg-branching-docs]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__iceberg.md` §Code Examples §Branch / Tag (v2+ Data Git-like) §Snapshot Ancestry [wiki-iceberg]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/wikis/lakehouse-wiki__nessie.md` §Architecture §Mechanism 1-5 §Reality check [wiki-nessie]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/specs/nessie/projectnessie__spec.html` [nessie-spec]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/diagrams/iceberg-v3-structure-doc.md` §3 Snapshot §15 Row Lineage Invariants [iceberg-v3-doc]
- `/mnt/c/Users/Lei/Documents/AiInfra/datalake_materials/datalake_materials/docs/iceberg/apache-iceberg__maintenance.html` §expire_snapshots §Snapshot Retention [iceberg-maintenance-docs]
