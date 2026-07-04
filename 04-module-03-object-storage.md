# Module 3 · 物理存储与对象存储语义

> 课程 Part II · 基础层
> 关联模块：M1（8 层架构 L1）→ M4（列式文件格式）→ M11（Catalog）

## 3.1 开篇 Why

L1 物理存储在 8 层架构里看似最"沉底"——它就是个放字节的地方。但 Lakehouse 这一栈的所有协议选择都直接被 L1 的语义约束反向塑形：

- Iceberg 为什么用"metadata.json 原子切换"而不是文件锁？因为对象存储没有目录级原子 rename；
- Iceberg spec 为什么要求"O(1) remote calls to plan the files for a scan" `[iceberg-spec-source.md §Goals]`？因为对象存储的 LIST 是 O(n) 且贵；
- REST Catalog 为什么搞 Vended Credentials？因为对象存储的 IAM 是云厂商各自的；
- Lance 为什么自造文件格式而不是用 Parquet？因为对象存储的"大 page + 部分页读"比"row group + 顺序读"更适配云对象存储的访问模式 `[lancedb__format-file.html §Disk Pages]`。

本模块拆解三件事：(1) 对象存储 vs 块存储 vs 文件存储的语义差异；(2) S3 / OSS / GCS 各自的语义陷阱；(3) 存算分离的代价与补偿手段。

## 3.2 主体 How

### 3.2.1 三类存储抽象 · 一张表说清

| 维度 | 块存储 (EBS / 本地 NVMe) | 文件存储 (EFS / NAS / HDFS) | 对象存储 (S3 / OSS / GCS) |
|---|---|---|---|
| **寻址单位** | 固定大小块（512B-4KB） | 文件路径 + 字节偏移 | object key（整体不可变） |
| **随机写** | 支持 | 支持（POSIX） | 不支持（写一次） |
| **追加写** | 支持 | 支持 | 不支持（需重写整个 object） |
| **原子 rename** | 文件系统支持 | 支持 | **不支持**（S3 等"伪 rename"是 copy+delete） |
| **目录 listing** | 不适用 | O(n) | O(n) 且**强一致但慢** |
| **元数据** | inode | POSIX 元数据 | 自定义 metadata（key-value，受限大小） |
| **一致性** | 强一致 | 强一致 | S3 2020 后强一致；OSS / GCS 视配置 |
| **典型吞吐** | GB/s 级，受限于单盘 | GB/s 级，受限于集群 | GB/s 级，但**listing 慢** |
| **成本（每 GB 月）** | 高（$0.10-0.50） | 中（$0.30-1.0） | 低（$0.023 标准 / $0.004 归档） |
| **典型用途** | 数据库 / 临时数据 | 共享文件系统 | 湖 / 备份 / 静态网站 |

维基百科对对象存储的定义 `[wikipedia__object-storage]`：

> "Object storage (also known as object-based storage) is a computer data storage architecture that manages data as objects, in contrast to other storage architectures like file systems which manage data as a file hierarchy, and block storage which manages data as blocks within sectors and tracks."

每个对象由三部分：**数据本身** + **可变长的自定义 metadata** + **全局唯一 key**。API 通常是 REST 风格的 CRUD（PUT / GET / DELETE / LIST）。

### 3.2.2 对象存储语义的关键陷阱

把对象存储当文件系统用是 Lakehouse 最常见的反模式。下面是五个最容易踩的陷阱：

#### 陷阱 1 · listing 一致性

S3 在 2020 年 8 月之后才提供 "strong read-after-write consistency"（包括 list-after-write）。但 OSS / GCS / Azure Blob 各自配置不一，跨云部署时务必查证。即使强一致，**list 的延迟仍然高于 GET**，且大 prefix 的 list 仍然是 O(n) 次 API 调用。

Iceberg spec 之所以坚持"scan planning 用 O(1) calls" `[iceberg-spec-source.md §Goals]`，就是为了绕过 listing——manifest 树用元数据文件指针链而非目录 list。Lance 也采用同样思路——manifest 直接列出所有 fragment 文件路径，不依赖目录 list `[lancedb__format-table.html §Manifest]`。

#### 陷阱 2 · etag 不可用作业务版本

S3 etag 在普通 PUT 时是 MD5；但在 multipart upload 时是"分块 MD5 拼接 + -N 后缀"，**不等于文件 MD5**。Iceberg 的 commit 校验不依赖 etag，而是依赖 manifest 内记录的 file-path + file-size + 任意自定义元数据。Lance 也类似。

社区常见错误：用 etag 做幂等性判断（"如果 etag 没变就不重写"）。这在 multipart 上会错。

#### 陷阱 3 · conditional write 不等于 CAS

S3 在 2024 年才正式 GA 了 `If-Match` / `If-None-Match` 条件 PUT（基于 etag）。这给"对象存储原生 CAS"带来了可能，但要注意：

- 仅适用于"同 key"的条件写；
- 不跨 key；
- 不原子跨多个 object。

所以 Iceberg 的 commit 还是要靠 Catalog 持有"指针 → metadata.json"的 CAS，而不是直接对 metadata.json 做 conditional PUT（虽然技术上可以，但实现选择通常更倾向走 Catalog）。

#### 陷阱 4 · atomic rename 不存在

HDFS 时代 Hive 把 commit 实现为"写 _tmp 后 rename 到正式路径"，因为 HDFS rename 是原子的。S3 的"rename"是 copy + delete 两次操作，**不原子**——并发 commit 时会出现"两个 writer 都看到了空目标，于是都成功 rename"的脏状态。

Iceberg spec 明确说 `[iceberg-spec-source.md §File System Operations]`：

> "Tables do not require rename, except for tables that use atomic rename to implement the commit operation for new metadata files."

即"如果文件系统不提供 rename，commit 必须走另一条路"。这条路就是 Catalog 的 CAS。

#### 陷阱 5 · 不可变 object 导致的"删除延迟"

DELETE 在对象存储是逻辑删除；真正释放空间依赖 lifecycle policy。Iceberg 的 `expire_snapshots` + `remove_orphan_files` 就是为了把"逻辑删除"显式化为"可被回收" `[lakehouse-wiki__iceberg §Section 6]`。漏掉这一步会让存储成本悄悄翻倍。

### 3.2.3 S3 / OSS / GCS 语义差异矩阵

| 语义 | AWS S3 (2024+) | 阿里云 OSS | Google Cloud Storage | Azure Blob (Gen2) |
|---|---|---|---|---|
| **read-after-write 一致性** | 强一致（含 list） | 强一致 | 强一致 | 强一致 |
| **conditional PUT** | `If-Match` / `If-None-Match` GA 2024 | 基于 x-oss-copy-source-if-match | `ifGenerationMatch` | `If-Match` / `If-None-Match` |
| **multipart upload** | 支持，etag 不是 MD5 | 支持，etag 行为同 S3 | 支持，etag 是 md5 + 多段拼接 | 支持，block list |
| **批量 delete** | 1000 keys / 请求 | 1000 keys / 请求 | 100 keys / 请求 | 256 / 请求 |
| **list API** | GET Bucket v2 | GetBucket (list-objects) | listObjects | listBlobsFlat |
| **目录层级** | 仅 key prefix | 仅 key prefix | 仅 key prefix | 真目录（Gen2 hierarchical） |
| **典型 commit 方案** | Conditional PUT 或 Catalog CAS | Catalog CAS | Conditional PUT 或 Catalog CAS | Catalog CAS |
| **跨 region 复制** | CRR 跨 region | 跨 region 复制 | turbo replication | GRS |

### 3.2.4 存算分离的代价与补偿

存算分离（disaggregated storage and compute）是 Lakehouse 的物理基础：存储在对象存储（按 GB 计费、低成本、容量无限），计算在弹性集群（按 vCPU 计费、按需扩展）。但分离不是免费午餐：

| 代价 | 表现 | 补偿手段 |
|---|---|---|
| **网络 I/O 放大** | 计算节点要拉远端字节，单次 scan 跨网络 | 引擎层向量化 + 本地 SSD 缓存（Iceberg / Lance 都支持）|
| **元数据访问延迟** | 每次查询都要 GET metadata + manifest list + manifest | 客户端元数据缓存（Iceberg 原生 TTL 30s-5min）`[lakehouse-wiki__iceberg-rest-catalog §4]` |
| **commit throughput 上限** | Catalog 是单一 CAS 点 | 客户端按 ID 限流 commit QPS + exponential backoff + rebase `[lakehouse-wiki__iceberg-rest-catalog §7]` |
| **小文件爆炸** | 大量小文件 → 元数据膨胀 + listing 慢 | 定期 `rewrite_data_files` + 目标文件大小 256-512MB `[lakehouse-wiki__iceberg §Section 6]` |
| **跨 region 流量费** | 跨 region 读 → 出口流量费 | 同 region 部署计算集群 + 生命周期 tiering 到归档 |

#### 典型部署拓扑

```
[计算集群 / Spark / Trino / LanceDB]
        |
        | (HTTPS + Bearer token)
        v
[REST Catalog Service (Polaris/Unity/Nessie)] --- CAS ---> [元数据 DB (Postgres/MySQL)]
        |
        | (Vended Credentials → STS 临时 token)
        v
[对象存储 S3/OSS/GCS]
        |
        +--- data/ (Parquet / Lance / ORC)
        +--- metadata/ (metadata.json / manifest.avro)
        +--- puffin/ (sidecar 索引)
```

REST Catalog 在这里扮演两个角色 `[lakehouse-wiki__iceberg-rest-catalog §2-§3]`：

1. **元数据访问的协议端点**：`load_table` / `commit_table` 等标准化 API；
2. **凭证代理**：通过 AWS STS（或对应云的 IAM）签发限定到该表的临时 token（Vended Credentials），客户端不持有长期 S3 Key。

#### Vended Credentials 的细节

Vended Credentials 是 REST Catalog 的关键安全设计 `[lakehouse-wiki__iceberg-rest-catalog §3 机制 1]`：

```
客户端 → REST Catalog（带 OAuth Bearer）
              ↓
              判定权限范围
              ↓
              AWS STS AssumeRole（限定到该表 S3 prefix）
              ↓
              返回临时 token（TTL ~15 min）
              ↓
客户端 ← 临时 token
客户端 → S3 直读
```

收益：每表独立 token + 每次访问有审计链 + 多租户隔离。代价：每 15 min 要刷一次 token，引擎层需要 prefetch。

### 3.2.5 Scan Planning · 从客户端到服务端的转移

随着表规模扩大，客户端下载 metadata.json + manifest list + manifest 的成本会上升。Iceberg REST Catalog 1.5+ 引入了 Scan Planning 端点 `[lakehouse-wiki__iceberg-rest-catalog §3 机制 3]`：

```
POST /v1/{prefix}/namespaces/{ns}/tables/{table}/plan
body: { snapshot-id, filter, case-sensitive }
response: { plan-tasks: [...] }
```

服务端完成剪裁、split 生成，客户端只拿到"该读哪些 file 的哪些 row range"。这把存算分离从"网络放大"进一步推向"元数据也分离"：

| 阶段 | 客户端职责 | 服务端职责 |
|---|---|---|
| **传统 REST Catalog** | 下载 metadata + 剪裁 + 生成 split | 持指针 + CAS |
| **Scan Planning** | 执行 split | 剪裁 + split 生成 + 用服务端私有索引 |

收益：

- 客户端不下载元数据 → 移动 / 边缘场景可行；
- 服务端可用 Bloom / 额外索引做更精确剪裁；
- 多租户元数据不完全暴露 → 安全收益。

风险：

- 服务端成本上移；
- 客户端和服务端升级不同步 → `/v1/config` 协商至关重要 `[lakehouse-wiki__iceberg-rest-catalog §7]`。

### 3.2.6 性能基线

来自 Lakehouse Wiki 的工业基线 `[lakehouse-wiki__iceberg-rest-catalog §5]` `[lakehouse-wiki__iceberg §Section 4]`：

| 操作 | 典型延迟 |
|---|---|
| Load Table（读 metadata） | 5-30 ms（含 REST 一跳 + 元数据 DB） |
| Commit（CAS 成功） | 10-100 ms |
| Commit（冲突重试） | 每次 +数十 ms |
| Scan Planning（服务端） | 大表数百 ms（替代客户端秒级下载 manifest） |
| 单 Parquet 文件 scan | 100+ MB/s（单 executor） |
| Planning 10M 文件表 | Iceberg 数百 ms vs Hive LIST 分钟级 |
| commit QPS（单 REST 节点） | 1k-5k |
| 元数据 DB 健康 | 10k+ 表 |
| 单表最大规模 | PB 级（Netflix 案例） |

## 3.3 陷阱与边界

**陷阱 1 · 用 EFS / NFS 当湖底。** 文件存储看似"POSIX 兼容、好迁移"，但容量无限 + 极低单 GB 成本的优势都没了；且 POSIX 元数据操作跨网络开销大。除非有强 POSIX 依赖（如某些 HPC 工作流），否则不要用文件存储当湖底。

**陷阱 2 · 把 Catalog 当元数据存储。** Catalog 持的是"指针 → metadata.json"，**不存**字段统计、不存 partition 数据、不存 ACL（ACL 在治理系统里）。把 Catalog 当数据库用是反模式，commit QPS 会撞天花板。

**陷阱 3 · 跨 region 部署计算集群。** 数据在 region A，计算在 region B，每次 scan 跨 region 网络往返 + 出口流量费。代价常常超过计算节点的节省。

**陷阱 4 · Vended Credentials 配错。** 客户端依然持有长期 S3 Key "以防万一" → 权限泄漏风险。审计应明确禁止长期凭证出环境。

**陷阱 5 · 多 Catalog 混用。** Spark 用 HMS，Trino 用 Glue，Flink 用 REST——commit 不一致，脏 commit / 找不到表 / 元数据漂移。统一到 REST Catalog 是 2024+ 的共识 `[lakehouse-wiki__iceberg-rest-catalog §1]`。

**边界 · 对象存储不擅长的工作负载。** 极高 QPS 点查（每秒 10 万+）、极低延迟（<10ms）、强事务（跨多对象原子写）——这些都不是对象存储的场。需要它们时要么走专门引擎（Lakebase / HTAP / Redis 缓存层），要么走块存储 + 关系库。

## 3.4 参考文献列表

本地来源：
- `wikis/wikipedia__object-storage.html` §Architecture, §Differences between key-value and object stores, §Implementation
- `wikis/lakehouse-wiki__iceberg-rest-catalog.md` §1, §2, §3, §4, §5, §7
- `wikis/lakehouse-wiki__iceberg.md` §Section 2 (Architecture), §Section 4 (Performance), §Section 6 (Maintenance)
- `specs/iceberg/apache-iceberg__spec-source.md` §Goals, §File System Operations, §File Locations in Metadata
- `specs/lance/lancedb__format-file.html` §Disk Pages, §No Row Groups, §Reading Strategy
- `specs/lance/lancedb__format-table.html` §Manifest, §External Manifest Store

外部参考：
- Apache Iceberg Project, *Iceberg Table Spec*, §File System Operations
- AWS, *S3 Strong Read-After-Write Consistency* (2020-08 announcement)
- Project Polaris / LanceDB REST Catalog specs
- *Exploiting Cloud Object Storage for Concurrent Data Processing* (TU München, VLDB 2023) — 本地 PDF 暂未提取，可用 wikis 替代
