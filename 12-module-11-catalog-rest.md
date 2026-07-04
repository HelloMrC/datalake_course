# Module 11 · Catalog 全景与 Iceberg REST 协议

> Part V Catalog 与治理层 · 第 1 讲
> 来源：[lakehouse-wiki__catalog-strategy] · [lakehouse-wiki__catalog-landscape] · [lakehouse-wiki__iceberg-rest-catalog] · [lakehouse-wiki__polaris] · [lakehouse-wiki__unity-catalog] · [lakehouse-wiki__nessie] · [lakehouse-wiki__gravitino] · [iceberg-rest-catalog-openapi]

## Why · Catalog 为什么从"字典表"升级成"治理平面"

Hive Metastore (HMS) 时代的 Catalog 是"表注册中心"——对象类型 = Table + Partition + Column，协议 = Thrift RPC，权限/血缘/审计全部外接（Ranger / Sentry / Atlas / DataHub）。这套在 Hadoop 数仓里跑了十年，但 2024-2026 湖仓时代暴露三个缺口：

1. **多模资产无处安放**：向量索引、ML 模型、Volume（非结构化文件）、AI Function——HMS schema 装不下。
2. **协议封闭**：Thrift + Hive schema，新引擎要适配就得改 client；多引擎 × 多 Catalog 矩阵爆炸。
3. **治理碎片化**：权限在 Ranger、血缘在 DataHub、审计在各处——合规查询"谁访问了这张表"无法回答。

[lakehouse-wiki__catalog-strategy §1] 把范式转变概括为："Catalog 从'字典表'升级成了'治理平面'"。这是 2024-2026 lakehouse 架构最重要的变化之一。本讲把这条演进线讲清楚，重点深挖 Iceberg REST Catalog 协议（所有新 Catalog 的基线），最后给出选型决策树。

## How · 演进史、选手对比、协议深挖

### 1. 演进史三阶段（[lakehouse-wiki__catalog-strategy §5]）

```
阶段 1 · 字典时代 (2010s)        阶段 2 · 协议时代 (2020-2023)        阶段 3 · 治理平面时代 (2024-2026)
┌──────────────────────┐         ┌──────────────────────┐            ┌──────────────────────┐
│ HMS · 只注册表         │         │ Iceberg REST Catalog  │            │ UC OSS · Polaris TLP │
│ 权限/血缘/审计全部外接  │ ──→    │ 引擎可插拔             │ ──→       │ Gravitino TLP        │
│ Thrift RPC            │         │ 治理仍外接             │            │ Catalog 直接管        │
│                       │         │ 多引擎同读写            │            │ 表 + 向量 + 模型 + V  │
└──────────────────────┘         └──────────────────────┘            └──────────────────────┘
```

阶段 3 的关键事件：

- **2024-06**：Databricks 把 Unity Catalog 核心 OSS（LF AI & Data 沙箱）
- **2024-08**：Snowflake 把 Polaris 捐给 Apache 孵化器
- **2025-06-03**：Gravitino 毕业 Apache TLP
- **2026-02-19**：Polaris 毕业 Apache TLP（1.3+ 是首个 TLP 系列版本）

### 2. 六大选手对比（[lakehouse-wiki__catalog-landscape]）

| 维度 | HMS | Iceberg REST | Nessie | Unity Catalog | Polaris | Gravitino |
|---|---|---|---|---|---|---|
| **定位** | 传统注册中心 | 协议标准 | Git-like | 多模资产+治理 | 纯净 REST+权限 | 多源联邦 |
| **多模资产** | ❌ | ❌ | 部分 | ✅ 最全 | ❌ | 部分 |
| **协议** | Thrift | REST | 自有+REST | 自有+REST | REST | 适配多种 |
| **分支/标签** | ❌ | ❌ | ✅ | 限定 | ❌ | ❌ |
| **RBAC** | 靠 Ranger | 实现决定 | 实现决定 | ✅ 最强 | ✅ | 部分 |
| **血缘/审计** | ❌ | ❌ | 部分 | ✅ | 审计 | ✅ |
| **成熟度** | 最高 | 协议成熟 | 中高 | 中 | 新 | 新 |
| **生态锚点** | Hadoop | Iceberg 社区 | Dremio | Databricks/LF | Snowflake | Datastrato |

### 3. 各家设计差异

#### 3.1 HMS · 锁为基础的存量兼容

- 设计假设：对象 = Table+Partition+Column，Thrift RPC，表锁
- 唯一存在理由："你已经在跑"
- v4.0 将废弃 file-system based commit（unsafe in object stores）
- 2026 年新项目不应选 HMS，只作为兼容层

#### 3.2 Nessie · Git-like 工作流（[lakehouse-wiki__nessie]）

核心：跨表原子 commit + branch/tag/merge。

```
Commit C  (parent=B, op=[add_table(a)])
Commit B  (parent=A, op=[update_metadata(b)])
Commit A  (root)
```

每写一次 = 一个 commit，分支指向某 commit，**切换分支几乎零成本**（只改指针）。

**原子性边界（重要）**：
- ✅ 通过 Nessie Catalog 的写入参与跨表事务
- ❌ 绕过 Nessie 直接写 S3 的不参与
- ❌ 多引擎混用（Trino 用 Nessie，Spark 用 HiveCatalog 同时写同表）→ Nessie 只看到 Trino 那半

**典型场景**：ETL 失败半截污染生产表 → 在 branch 上跑，失败丢弃；数据发布前 review → diff 两个 branch；审计 → checkout tag。

**与 Iceberg spec multi-table commit 的区别**：

| 维度 | Nessie 跨 commit | Iceberg REST multi-table |
|---|---|---|
| 粒度 | Catalog 级 commit graph | 单次 REST API 调用 |
| 典型场景 | 长期 ETL branch / WAP | 单应用协调 2-3 表原子写 |
| 分支能力 | first-class | 无 |
| 实现复杂度 | 高（要 Nessie server） | 中 |

**Version Store 选型**：RocksDB（测试）/ JDBC Postgres（生产主流，HA）/ MongoDB / DynamoDB（AWS）/ BigTable（GCP）。生产推荐 Postgres + Multi-AZ。

**最大坑**：Nessie GC 和 Iceberg `expire_snapshots` 不能同时跑——前者是 mark-and-sweep 两阶段，后者会清掉前者还引用的 snapshot。**Nessie 栈下只用 Nessie GC 单一清理路径**。

#### 3.3 Unity Catalog · 多模资产 + 治理最强（[lakehouse-wiki__unity-catalog]）

**关键澄清：OSS ≠ 商业版**

| 能力 | UC OSS (0.x, LF 沙箱) | Databricks UC 商业 |
|---|---|---|
| 三层命名 + 基础 RBAC | ✅ | ✅ |
| Table CRUD + Iceberg REST 兼容 | ✅ | ✅ |
| Volume · Function · Model | 部分定义层 | ✅ 完整运行时 |
| Vector index / AI 资产 | ❌ 未完全开源 | ✅ |
| 列级 lineage | ⚠️ 实验 | ✅ 生产级 |
| 行级过滤 / 列级 mask | ❌ | ✅ |
| Delta Sharing | 协议定义 | 托管服务 + UI |

**最危险的误读**：把商业版的 AI 治理、列级 lineage、多模资产能力当成 OSS 能力。OSS 主要给核心 Catalog API + 基础 RBAC，"多模/AI-native"叙事大部分来自 Databricks 平台其他组件（MLflow / Photon / AI Gateway / Lineage service）配合 UC 治理入口——不是 UC OSS 单独能交付的。

**架构**：Clients (Spark/Databricks, Trino, Flink, MLflow) → UC Server (REST API + AuthN/AuthZ + Metadata Engine + Lineage Tracker + Audit Log + Delta Sharing) → Postgres (metadata) + S3/ADLS (data)。

**三层命名**：`catalog.schema.resource`，6 种资源类型（Table / Volume / Model / Function / Vector Index / Materialized View）共享一个权限模型：

```sql
GRANT SELECT ON prod_ai.recommender.user_features TO group_data;
-- 对 Model / Volume / Function 等同样语法
```

**列级 lineage**：解析 query plan，提取"哪些列被读→哪些列被写"，存到 lineage store。**异步**捕获，不适合实时——小时级治理审计可以。

**Iceberg REST 兼容**：UC 同时暴露 Iceberg REST 协议，非 Databricks 引擎（Trino / Spark OSS / Flink / Starburst）可读同一份 metadata。

#### 3.4 Polaris · 纯净 REST + RBAC（[lakehouse-wiki__polaris]）

**关键区分**：Apache Polaris (OSS) ≠ Snowflake Open Catalog (商业)。同代码库，不同产品。

- **定位**：Iceberg-native 纯实现（无协议扩展、无多模资产）+ RBAC
- **时间线**：Snowflake 2024-06 发布 Open Catalog → 2024-08-09 捐 Apache 孵化 → 2026-01 发布 1.3.0-incubating → 2026-02-19 毕业 TLP（18 个月孵化，6 个 release，~100 contributors）
- **核心能力**：Iceberg REST v1 协议 + Credential Vending（2026 新增 SigV4 / KMS per-catalog / location restrictions）+ 多云后端 + Generic Table (1.3 GA，支持非 Iceberg 表元数据)
- **不做**：向量表 / 模型注册 / lineage / Volume（留给上层）

**三层 RBAC**：

```
Principal (identity/user)
  ↓ assigned
Principal Role (identity role)
  ↓ assigned
Catalog Role (resource role)
  ↓ authorized to
Catalog / Namespace / Table
```

例：`sales_analyst` (Principal) 有 `analyst` (Principal Role) → 得到 `read_sales_catalog` (Catalog Role) → 授权 SELECT on `prod.sales.*`。

**Credential Vending 5 步**：

1. Client 携 OAuth token 调 Polaris
2. Polaris 验权限
3. Polaris 调 AWS STS，请求限定到特定 S3 prefix 只读的短期 token
4. 返回短期 token（TTL ~15 min）给 Client
5. Client 用短期 token 直连 S3

好处：客户端不持有长期凭证、最小权限、每次 vending 留审计痕迹。

**"纯净 = 能力外包"——叙事的另一面**（[lakehouse-wiki__polaris §Reality Check]）：

| 不做 | 代价（你或上层系统要补） |
|---|---|
| 多模资产（向量/模型/Volume） | 用 Unity / Gravitino / 自建治理层 |
| Lineage | OpenLineage / DataHub / 商业治理产品 |
| 业务字典/文档 | DataHub / Collibra / Alation |
| 数据质量 | Great Expectations / Soda |
| 自动压缩/表维护 | Snowflake Open Catalog 内置 / S3 Tables / 自建 Airflow |
| 企业级审计/合规 | 自己从 access log 聚合 |
| 高级权限（行级过滤/列级 mask） | Polaris 1.3 只到 table/Namespace 粒度；细粒度要 Databricks UC 商业或上层服务 |

结论：Polaris 适合**已有完整治理栈的团队**——它是干净的"表协议地基"，上面要自己拼。纯治理型团队直接上 Polaris + 其他栈，集成成本常被低估。

#### 3.5 Gravitino · 多源元数据联邦（[lakehouse-wiki__gravitino]）

**关键定位**：联邦层，不是新 Catalog。"桥接已有 Catalog 而非取代"。

**为什么采用 Gravitino**：大多数团队不是因为"联邦是理想架构"，而是因为**没法迁移**——已有 HMS 又有新 Polaris/UC，迁移预算不够；多云多 BU 各有 Catalog，组织阻力大；Data Mesh 设计就是多 Catalog。

**判断**：**从零起步，单 Catalog（Polaris / Nessie / UC / Glue）更简单清晰**。Gravitino 的价值不是"多 Catalog 是理想架构"，而是"当你不能迁移时给你统一治理"。

**架构**：上层引擎 (Spark/Trino/Flink/AI 框架) → Gravitino Server (统一 REST + Thrift) → 多个 Adapter（HMS / Iceberg REST / Paimon / Kafka / JDBC / Hudi / Fileset / Model）。

**统一命名空间**：`metalake.catalog.schema.table`，metalake 是租户隔离层。

**联邦的三个固有局限**：

1. **权限表达不对等**：HMS 无列级 mask，Glue 无行级 filter，Polaris 无 OAuth scope 等。Gravitino 的权限表达受"最低公分母"限制——表级 RBAC 可跨源统一；细粒度（列级 mask / 行级 filter）只在支持的后端生效，跨到 HMS 就退化或丢失。
2. **元数据一致性有同步延迟**：底层 Catalog 变更要传播到 Gravitino 才可见，秒到分钟级（看 adapter：HMS poll / Unity webhook）。不适合秒级 BI 仪表盘依赖最新 schema；治理/ETL 调度够用。
3. **无跨 Catalog 事务保证**：Gravitino 不是事务协调器。Spark join 两个后端的表最多"读一致"（各读各的 snapshot）；跨后端写无原子保证。跨表事务要 Nessie 或应用级 saga。

### 4. Iceberg REST Catalog 协议深挖（[lakehouse-wiki__iceberg-rest-catalog] + [iceberg-rest-catalog-openapi]）

**核心澄清**：REST Catalog 是协议（spec），不是产品。Polaris / Nessie / UC / Gravitino / Glue 都是实现（Glue 用自己的 API，不是 REST 实现）。

#### 4.1 端点概览（[iceberg-rest-catalog-openapi paths]）

| 类别 | 端点 | 用途 |
|---|---|---|
| Config | `GET /v1/config` | 客户端初始化、能力协商 |
| OAuth | `POST /v1/oauth/tokens` | 取 access token |
| Namespace | `GET/POST/DELETE /v1/{prefix}/namespaces` | 数据库级 CRUD |
| Table | `GET/POST/DELETE /v1/{prefix}/namespaces/{ns}/tables/{t}` | 表 CRUD |
| Rename | `POST /v1/{prefix}/tables/rename` | 重命名 |
| **Commit** | `POST /v1/{prefix}/namespaces/{ns}/tables/{t}` | 新元数据原子提交 |
| **Transaction** | `POST /v1/{prefix}/transactions/commit` | 多表事务 |
| View | `GET/POST/DELETE /v1/{prefix}/namespaces/{ns}/views/{v}` | 视图管理 |
| **Plan** | `POST /v1/{prefix}/namespaces/{ns}/tables/{t}/plan` | 服务端 scan planning |
| Plan fetch | `GET .../plan/{plan-id}` | 拉取 plan 结果（异步） |
| Plan cancel | `DELETE .../plan/{plan-id}` | 取消 plan |
| Tasks | `GET .../tables/{t}/tasks` | 拉 scan tasks |
| Register | `POST /v1/{prefix}/namespaces/{ns}/register` | 注册已有 metadata 文件 |
| **Credentials** | `GET .../tables/{t}/credentials` | 加载 vended credentials |
| Sign | `POST .../tables/{t}/sign` | 远程签名对象存储请求 |
| Metrics | `POST .../tables/{t}/metrics` | 上报查询 metrics |

#### 4.2 CAS（Compare-And-Swap）Commit 机制

Commit flow（[lakehouse-wiki__iceberg-rest-catalog §Commit Flow]）：

```
1. Client GET 读取当前 metadata
2. Server 返回 metadata v42 + base-location
3. Client 写新数据文件 + metadata v43 到对象存储
4. Client POST commit，requirements 字段声明 "current metadata 是 v42"
5. 满足 → 200 OK + 新 metadata v43
6. 已被提交 v43 → 409 Conflict (CommitFailedException)
   Client 重试或 rebase
```

**`requirements` 字段是 CAS 核心**——告诉服务端"我基于 v42 计算了这个变更，确保当前仍是 v42"。

`CommitTableRequest` schema（[iceberg-rest-catalog-openapi §CommitTableRequest]）：

```yaml
CommitTableRequest:
  required: [requirements, updates]
  properties:
    identifier:        # CommitTransactionRequest 时必须
      $ref: TableIdentifier
    requirements:      # CAS 条件
      type: array
      items: $ref: TableRequirement
    updates:           # 表 update 操作
      type: array
      items: $ref: TableUpdate
```

`CommitTransactionRequest`（多表事务）：

```yaml
CommitTransactionRequest:
  required: [table-changes]
  properties:
    table-changes:
      type: array
      items: $ref: CommitTableRequest   # 每个必须带 identifier
```

#### 4.3 Vended Credentials（短期 token 下发）

**机制**（[lakehouse-wiki__iceberg-rest-catalog §机制 1]）：

```
Client → REST Catalog (Bearer token)
Catalog 验 token + 决定授权范围
Catalog → AWS STS AssumeRole (限定到该表 S3 prefix)
返回短期 token (TTL ~15 min)
Client 用短期 token 直连 S3
```

**端点**：`GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials`，可带 `planId` 参数（关联服务端 scan planning 后的凭证范围）和 `referenced-by` 参数。

**好处**：

- 客户端不持有长期 S3 凭证
- 最小权限（每表独立 token）
- 每次数据访问有审计链
- 多租户隔离

**配置字段**：`storage-credentials` 在多个 response schema 里出现（LoadTableResponse / PlanTableScanResponse 等），是 vended credentials 的载体。

#### 4.4 Scan Planning（服务端下推）

**传统 Iceberg 读**：客户端下载 metadata.json → manifest list → 所有相关 manifest，自行做分区剪裁和 split 生成。大表单次元数据读取可达数十 MB。

**Scan Planning 端点**（spec 1.5+）：`POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan`，请求体 `PlanTableScanRequest` 包含 `snapshot-id` / `filter` / `case-sensitive` / `select-fields` 等。

响应三态（[iceberg-rest-catalog-openapi §planTableScan]）：

- **`completed`**：plan 完成，直接返回 file-scan-tasks + plan-tasks
- **`submitted`**：返回 `plan-id`，client 轮询 `fetchPlanningResult`
- **`failed`**：错误响应

异步 plan 还支持：

- `GET /plan/{plan-id}` 拉结果
- `DELETE /plan/{plan-id}` 取消（释放服务端资源）

**好处**：

- 客户端不下载元数据 → 移动/边缘场景可行
- 服务端可用 Bloom/额外索引做更精确剪裁
- 多租户元数据不完全暴露 → 安全收益
- 为 SaaS 形态湖仓铺路

**风险**：服务端成本上移；规划能力要扩容；client/server 升级不同步要优雅降级。

#### 4.5 OAuth2 + Vended Credentials 的分工

| 机制 | 目的 | 粒度 |
|---|---|---|
| OAuth2 | 认证（"你是谁"） | 客户端身份，每次 API 调用 |
| Vended Credentials | 授权到存储（"哪些 S3 对象可访问"） | 每表/每次读，STS 短期 token |

端到端：Client → IdP (OIDC) → access_token (JWT) → REST Catalog (Bearer) → 验 token + 授权范围 → AWS STS AssumeRole → 短期凭证 → Client → S3 直读。

#### 4.6 REST 兼容矩阵（2026-Q2，[lakehouse-wiki__iceberg-rest-catalog §机制 5]）

| 能力 | Polaris | UC OSS | Nessie | Gravitino |
|---|---|---|---|---|
| Tables CRUD | ✅ | ✅ | ✅ | ✅ |
| Namespaces | ✅ | ✅ | ✅ | ✅ |
| Views | ✅ | 部分 | ✅ | 部分 |
| Branches/Tags | ✅ | 部分 | ✅ (+Nessie 跨表分支) | 取决底层 |
| Multi-table Transaction | 部分 | ❌ | ✅ 原生 | ❌ |
| Vended Credentials | ✅ SigV4 v1.3 | 部分 | 部分 | 取决底层 |
| Scan Planning | 2026 roadmap | ❌ | ❌ | ❌ |
| OAuth2 | ✅ | ✅ | ✅ | ✅ |

AWS Glue **不是** Iceberg REST 实现——用自己的 API。

#### 4.7 性能数字（[lakehouse-wiki__iceberg-rest-catalog §5]）

| 操作 | 典型延迟 |
|---|---|
| Load Table | 5-30ms |
| Commit (CAS 成功) | 10-100ms |
| Commit (冲突重试) | 每次尝试 +数十 ms |
| Namespace list | < 10ms |
| QPS（单 REST 节点） | 1k-5k |
| 元数据 DB 规模 | 10k+ tables 健康 |

### 5. Catalog 选型决策树（综合 [lakehouse-wiki__catalog-strategy §3] + [lakehouse-wiki__catalog-landscape §决策树]）

```
1. 大量 HMS 存量?
   └─ 是 → Iceberg REST Catalog (Polaris/UC OSS) 包裹 HMS, 逐步迁移
2. 主负载是 AI/ML + 向量 + 模型管理?
   └─ 是 → Unity Catalog (OSS 或商业版)
3. 强调数据 Git-flow · 分支发布 · 审计?
   └─ 是 → Nessie + 外接治理
4. 想要最"纯净" Iceberg 协议 · 自己加治理?
   └─ 是 → Polaris
5. 多个元数据源 (多 HMS / 多集群 / 多外部仓库)?
   └─ 是 → Gravitino 作为中间层联邦
```

**反向排除**：

- 2026 年新项目不应以 HMS 为主，只作为兼容层
- 没有 Databricks 预算且只需纯 Iceberg → UC OSS 可能太重 → Polaris
- 多模资产（向量/模型）是主需求 → Nessie 能力有限
- 需要一等 Model/Vector 支持 → Polaris 目前不覆盖 → UC
- 需要跨云部署 → AWS Glue 锁定太强

### 6. 迁移路径（[lakehouse-wiki__catalog-strategy §7]）

> 千万不要"一次性迁移全部"

- **Phase 1 (0-3 月)**：新负载接新 Catalog（Polaris / UC OSS）；旧负载保留 HMS
- **Phase 2 (3-12 月)**：按业务线优先级迁移；权限模型映射；血缘补充
- **Phase 3 (12+ 月)**：HMS 降级为只读归档；新写入全走新 Catalog；审计合规原生实现

**三大迁移坑**：

1. **权限映射痛**：HMS GRANT 表和 UC/Polaris RBAC 模型不等价 → 提前盘点 GRANT 表
2. **扩展字段对齐**：自定义元数据字段升级 Iceberg 协议时冲突 → 不要造字段，用官方扩展点
3. **Catalog 本身单点**：HA/backup/recovery 应遵循数据库级标准

## 陷阱与边界

1. **OSS vs 商业版混淆**（[lakehouse-wiki__polaris §Key Distinction] + [lakehouse-wiki__unity-catalog §Key Distinction]）：UC OSS 和 Databricks UC 商业版同名能力差距巨大；Polaris OSS 和 Snowflake Open Catalog 也是。**最危险的误读**是把商业版的 AI 治理/列级 lineage/多模资产能力当成 OSS 能力。
2. **Polaris "纯净"= 能力外包**：选 Polaris 时低估了 lineage / 行级过滤 / 多模资产的补齐成本。已有完整治理栈的团队才适合 Polaris，纯治理型团队直接上 Polaris + 其他栈，集成成本常被低估。
3. **Gravitino 当成迁移工具**：联邦不是迁移，数据还在原 Catalog；原目录坏了 Gravitino 救不了。权限策略在 Gravitino 层声明但底层不支持 → 实际未执行。
4. **Nessie GC 和 Iceberg expire_snapshots 同时跑**：最常见 Nessie 生产事故——前者还引用的 snapshot 被后者清掉，查询报"snapshot not found"。Nessie 栈下只用 Nessie GC 单一清理路径。
5. **Nessie 跨表原子性边界**：只对"通过 Nessie Catalog 的写入"生效；绕过 Nessie 直接写 S3 不参与；多引擎混用同一表时 Nessie 只看到一部分。生产必须确保所有写都过 Nessie。
6. **REST Catalog commit 无限重试**：高冲突率 + 简单重试 → CPU 峰值。应该 exponential backoff + rebase，服务端 30s 超时。
7. **Vended Credentials 不配置**：给客户端长期 S3 Key → 权限泄漏。OAuth2 + Vended Credentials 是分工：前者认证，后者授权到存储，缺一不可。
8. **元数据 DB 单点**：REST Service 多副本但 Postgres/MySQL 不 HA → 单点故障。Postgres 主从 + 定时备份是最低要求。
9. **协议版本不匹配**：客户端新协议、服务端旧 → 必须先调 `/v1/config` 协商。
10. **跨 Catalog 读依赖协议一致**：A Catalog 建的表 B Catalog 能读，前提两边都实现 Iceberg REST。Glue 用自己 API 不是 REST 实现，跨 Catalog 互操作有额外工作。
11. **Scan Planning 服务端成本**：plan 端点把元数据读取从客户端搬到服务端，省了客户端带宽但服务端要扩容；客户端 / 服务端升级不同步要优雅降级设计。
12. **UC OSS 当成"多模 Polaris"**：UC 概念强但"OSS 落地摩擦高"——更接近"Databricks 平台治理入口的开源片段"。中立团队谨慎。
13. **Catalog 单点 Catalog 自身瓶颈**：一体化后所有访问过 Catalog，commit 吞吐成为关键指标。预估 commit QPS 上限，必要时按业务线拆 Catalog。

## 参考文献

- [1] [lakehouse-wiki] Catalog · 策略 · 选型决策树. `/wikis/lakehouse-wiki__catalog-strategy.md`
- [2] [lakehouse-wiki] Catalog 全景对比. `/wikis/lakehouse-wiki__catalog-landscape.md`
- [3] [lakehouse-wiki] Iceberg REST Catalog · 跨引擎元数据协议. `/wikis/lakehouse-wiki__iceberg-rest-catalog.md`
- [4] [lakehouse-wiki] Apache Polaris. `/wikis/lakehouse-wiki__polaris.md`
- [5] [lakehouse-wiki] Unity Catalog · 模态数据 + AI 资产统一目录. `/wikis/lakehouse-wiki__unity-catalog.md`
- [6] [lakehouse-wiki] Project Nessie · Git-like Lakehouse Catalog. `/wikis/lakehouse-wiki__nessie.md`
- [7] [lakehouse-wiki] Apache Gravitino · 多源元数据联邦. `/wikis/lakehouse-wiki__gravitino.md`
- [8] Apache Iceberg. *REST Catalog API OpenAPI*. `/specs/iceberg/apache-iceberg__rest-catalog-openapi.yaml`
- [9] Apache Polaris. *Catalog OpenAPI*. `/specs/polaris/apache-polaris__catalog-openapi.yaml`
- [10] Unity Catalog. *OpenAPI*. `/specs/unity-catalog/unitycatalog__openapi-all.yaml`
- [11] Project Nessie. *Spec*. `/specs/nessie/projectnessie__spec.html`
