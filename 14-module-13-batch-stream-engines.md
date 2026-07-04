# Module 13 · 批查询与流计算引擎

> Part VI · 计算与查询引擎层 · 第一讲
> 上承 Module 6/7/8（表格式）与 Module 11/12（Catalog），下接 Module 14（OLAP 加速与 Lakebase）

## 开篇 Why

表格式（Iceberg / Paimon / Lance）只是数据"如何躺在对象存储上"的契约。真正回答用户 SQL、把"一堆 Parquet 文件"变成"一个可查询的关系"的，是计算与查询引擎层。这层在 AI 数据湖生态中扮演两个不可替代的角色：

1. **把协议翻译成执行计划**：表格式规范只规定了 manifest / snapshot / deletion vector 的语义，是否下推、是否做谓词裁剪、是否用 row-group 统计、是否走列裁，全靠引擎实现。同一份 Iceberg 表，Spark、Trino、DuckDB 的扫描代价可以差一个数量级。
2. **连接流与批的语义桥梁**：CDC 入湖、增量计算、回填 ETL、ML 训练数据快照——这些工作流天然要求"同一份数据"既能流读也能批读。引擎如何对接表格式的 snapshot / changelog，决定了"流批统一"是真统一还是仅是 PPT。

资深架构师在本层关注的不是"哪个引擎跑得快"，而是三件事：**引擎与表格式的耦合面在哪、流批统一走哪条路径、什么时候应该让引擎下台让 OLAP 加速器或 Lakebase 接手**。本讲按"每个引擎一节"展开——批侧 Spark / Trino / DuckDB / DuckLake，流侧 Flink / Fluss / Kafka-Redpanda——每节统一按"定位 → 架构图 → 执行模型 → 优化器/容错 → 湖表集成面"五维展开；末尾用流批统一三路径与选型矩阵收束。

## 主体 How

### 零 · 演进史：从批到流到流批统一

要理解为什么数据湖需要"批"和"流"两类引擎，必须把它们放回历史脉络——每一类技术都是被具体业务问题"逼"出来的，不是工程师在白板上画出来的。本节按时间顺序还原"业务诉求 → 技术响应 → 留下的新问题"的链条，最后用一张跨模式对比表收束。

#### 0.1 第一阶段（2000s）· 批处理的诞生：MapReduce 与"夜间跑批"

**业务场景**：2004 年前后，Google 每天要在数十 TB 的网页索引数据上跑 PageRank、倒排索引构建、日志分析。当时的解决方案是大型机 + 商业 OLAP 数据库（Teradata / Oracle），但成本高、扩展性差，无法承载 Web 规模数据。Google 在 2004 年 OSDI 发表 MapReduce 论文，把"分布式数据处理"简化为 `map` + `shuffle` + `reduce` 三步原语，配合 GFS（2003）和 Bigtable（2006）构成"三件套"。

**MapReduce 解决的核心问题**：

- **故障常态化下的容错**：在数千台廉价机器上跑几小时作业，磁盘坏、机器宕是常态。MapReduce 把任务切成多个 map task + reduce task，每个 task 失败可独立重试，不让整个作业从头跑。
- **顺序外存访问**：数据从 GFS 流式读入 map，map 输出落到本地磁盘，shuffle 拉到 reduce 端再落盘——全程顺序 I/O，避免随机访问拖累廉价磁盘。
- **开发者门槛降低**：业务只需写 map 与 reduce 函数，框架管并行、容错、shuffle——把"分布式编程"从 PhD 工作变成"写两个函数"。

**Hadoop（2006）** 把 MapReduce 开源化，Yahoo / Facebook / LinkedIn 跟进。这一代的核心范式：**"数据先落盘 → 夜间跑批 → 次日见结果"**，即 T+1 模型。

**T+1 模型留下的痛点**（催生下一代的种子）：

1. **延迟太长**：业务方早上 9 点看到的报表是昨晚 23 点跑完的数据——中间有 10 小时以上的滞后。运营、风控、广告投放等场景对"今天的事"完全瞎眼。
2. **写 MapReduce 太痛苦**：业务方想要的是 SQL，但 MapReduce 是 Java API。每写一个聚合都要 200 行 Java。Hive（2008）应运而生——把 SQL 翻译成 MapReduce DAG，但底层仍是批。
3. **中间结果落盘**：每个 MapReduce 作业之间用 HDFS 文件衔接。多步 ETL（读取 → 清洗 → 聚合 → join）每一步都写盘、读盘，I/O 浪费严重。10 步 ETL 可能 70% 的时间在写 / 读中间结果。
4. **机器学习 workload 不友好**：ML 训练需要多 epoch 反复读同一份数据，MapReduce 是"读一次 → 处理 → 写出"的单遍模型，每次 epoch 都重新从 HDFS 读，没有内存缓存。

#### 0.2 第二阶段（2010s 初）· Spark 与内存批处理

**业务场景**：2010 年前后，UC Berkeley AMPLab 在做机器学习研究时被 MapReduce 的"中间结果落盘"反复折磨——一个迭代算法跑一晚上，90% 时间在写 / 读 HDFS 中间文件。Spark 2012 年的 NSDI 论文（Zaharia 等）提出 **RDD（resilient distributed dataset）**——一个不可变、分布式、可重建的多集合，通过 lineage（血缘）实现容错，**关键差异是中间结果可以留在内存** `[usenix-nsdi__spark-rdd-zaharia-2012]`。

**Spark 解决的核心问题**：

- **中间结果内存化**：RDD 的 transformation 链形成 DAG，可以在内存里 pipeline 执行，不必每步落盘。迭代 ML workload 比 MapReduce 快 10-100×。
- **lineage 容错**：RDD 不可变 + 血缘链——某段 partition 丢失时，Driver 重放该 partition 的 transformation 重建，不需要像 MapReduce 那样靠任务重试 + 落盘副本来容错。
- **统一编程模型**：RDD 之上提供 DataFrame / Dataset / SQL / Streaming / MLlib / GraphX 一站式 API——业务不再需要 MapReduce + Storm + Mahout 三套栈。

**Spark 的演进补丁**（每一步都是被业务痛点催的）：

| 时间 | 补丁 | 解决的业务痛点 |
|---|---|---|
| 2015 (Spark 1.5) | **DataFrame + Catalyst 优化器** `[databricks__spark-sql-sigmod-2015]` | RDD API 对数据科学家门槛高、性能依赖用户手工调优；Catalyst 把 SQL / DataFrame 自动优化（谓词下推、列裁、join 重排），性能超过手写 RDD |
| 2016 (Spark 1.6) | **Whole-Stage Codegen** | Catalyst 生成的物理计划仍是"算子树"，每行经过多个虚函数调用，CPU 浪费严重；把整段算子融合成一段 JIT 字节码，向量化执行 |
| 2018 (Spark 2.4) | **Structured Streaming** | 之前的 DStream API 是基于 RDD 的微批，无法用 Catalyst 优化；Structured Streaming 把流视为"无界 DataFrame"，复用 Catalyst + 同一套 DataFrame API |
| 2020 (Spark 3.0) | **AQE (Adaptive Query Execution)** | Catalyst 是静态优化，依赖统计估算；run 时某 stage 跑完后，AQE 可根据实际统计动态调整后续 stage（合并小 partition、把 SMJ 改 broadcast、split skewed partition） |
| 2026 (Spark 4.1) | **Real-Time Mode (RTM) + Declarative Pipelines (SDP)** | Spark Streaming 微批延迟仍在秒级，无法对线 Flink；RTM 把延迟压到亚秒；SDP 让用户声明 streaming table + materialized view，引擎管依赖、checkpoint、重试 |

**Spark 仍留下的痛点**：

1. **微批本质**：Structured Streaming 仍是"trigger 到了把新数据当一次 batch 跑"——亚秒级响应做不到，且对 event-time + watermark + complex state 的支持弱。
2. **大 shuffle 性能**：Spark 的 sort-merge join 在 TB 级 join 时仍要落盘 shuffle，性能远不如专门优化的 MPP。
3. **交互式 BI 不友好**：Spark 起作业要几十秒启动时间，对"点一下 dashboard 1 秒返回"的 BI 场景过重。

#### 0.3 第三阶段（2010s 中）· 交互式 BI 与 MPP：Presto/Trino、Impala

**业务场景**：2010 年前后，Facebook 内部数据科学家用 Hive 跑查询，等几分钟到几十分钟才出结果——而交互式探索是"提一个问题、看结果、再提下一个"的循环，等 10 分钟就忘了上一个问题。Facebook 在 2012 年开发 Presto，2013 年开源。同期 Cloudera 开发 Impala（2012），Google 内部开发 Dremel（2006 论文） → PowerDrill → BigQuery。

**MPP 路径解决的核心问题**：

- **亚秒到几十秒级交互式响应**：MPP 架构（Coordinator + Worker + exchange）+ 向量化执行 + pipeline 调度，避免 Spark 那种"起作业几十秒"的开销。
- **跨源联邦查询**：`[facebook__presto-sql-on-everything-icde-2019]` 提出把"SQL on everything"作为 Presto 的核心定位——同一个 SQL 可以 join MySQL + Hive + Kafka + S3 文件，业务不需要 ETL 把数据先汇聚。
- **读为主、轻量级写入**：Trino 设计哲学是"读为主"——湖上的回填、合并还是 Spark 的事，Trino 只做查询。这是与 Spark 在职责上的明确分工。

**MPP 路径留下的痛点**：

1. **不适合大表写入**：Trino 写入能力有限，无法承担 ETL 重活。
2. **不擅长超大 join**：MPP 的 exchange 走网络，超大 join 仍会 OOM。
3. **没有流能力**：MPP 是查询引擎，不处理"持续到达的事件"。

#### 0.4 第四阶段（2010s 初）· 流处理诞生：从 Storm 到 Flink

**业务场景**：2010 年前后，三件事让"夜间跑批"在某些场景彻底失效：

1. **实时反作弊 / 风控**：Google AdWords、Facebook 广告、淘宝交易都需要在请求到来时即时判断"这是不是欺诈"——延迟 10 小时的批结果毫无价值，钱已经损失了。
2. **CDC（Change Data Capture）入湖**：业务系统的 OLTP 数据库（MySQL / Oracle）持续产生 binlog，如何把变更实时同步到数据湖？夜间跑批意味着"白天的变更要等到明天才进湖"，对运营不可接受。
3. **IoT / 监控**：传感器、日志、监控指标持续到达，要求实时检测异常。

**第一代流处理 · Apache Storm（2011，Twitter 开源）**：提供"at-least-once"语义 + 元组级处理，但**没有状态管理**——业务要在内存里手动维护状态，故障后状态丢失，业务逻辑和容错逻辑纠缠。这让 Storm 难以承担"有状态的流处理"（窗口聚合、CEP、join）。

**第二代流处理 · Spark Streaming（2013）的微批路线**：把流切成小段（每段 1 秒），每段当一次小 MapReduce 跑。优势是复用 Spark 栈、容错简单（每个微批就是一次 RDD）；劣势是延迟下界 = 微批间隔，无法做到亚秒级。

**第三代流处理 · Apache Flink（2014，从 Stratosphere 孵化）的 event-at-a-time 路线** `[deb__apache-flink-stream-batch-single-engine]` `[wikipedia__apache-flink]`：

Flink 解决的核心问题：

- **真正的 event-at-a-time**：每来一条事件就触发算子，端到端延迟毫秒级，不再受"批间隔"约束。
- **状态管理一等公民**：state backend（heap / RocksDB）+ keyed state + operator state——窗口聚合、join、CDC 都依赖状态。状态在 TaskManager 常驻，跨事件保留。
- **Chandy-Lamport 分布式快照算法**：异步周期性 snapshot 状态与源 offset，失败时回放，实现 exactly-once `[apache-flink__checkpointing]`。核心机制是 **barrier**——Coordinator 向 source 注入 barrier，barrier 随事件流流向下游，每个算子在 barrier 处对齐后做状态快照。所有算子的 snapshot 组成全局一致快照。
- **event-time + watermark**：处理乱序事件的根本机制——watermark 是一个单调递增的时间戳标记，告诉算子"小于该时间戳的事件不会再来了"，从而触发窗口聚合。这是 Flink 区别于 Spark 微批的关键能力。

**Flink 留下的痛点（与下一阶段的种子）**：

1. **批是流的"远亲"**：Flink 1.x 的 DataSet API 与 DataStream API 是两套独立 API，业务写批要换 API、换思维。
2. **状态后端运维复杂**：RocksDB state 在 TaskManager 本地磁盘，扩缩容要 redistribute state，运维门槛高。
3. **流批结果不一定一致**：同一逻辑用流跑和用批跑，由于 join / 聚合的语义差异，结果可能对不齐——这是数据团队反复踩的坑。

#### 0.5 第五阶段（2010s 末-2020s）· 流批统一与湖原生流存储

**业务场景**：数据团队在 2018 年前后普遍陷入"Lambda 架构"困境——同一个业务逻辑要写两遍：批层（Spark + Hive）跑历史全量、流层（Flink + Kafka）跑实时增量，结果在 serving 层 merge。问题：

1. **两套代码两套语义**：业务逻辑变更要同时改批和流，且两者语义不完全一致（窗口定义、join 时机、迟到数据处理）。
2. **历史回填与实时衔接难**：发现昨天流处理 bug，要重算昨天的数据——必须用批跑历史全量，再用流接续。衔接点的"快照对齐"是手工活。
3. **状态在流引擎本地，湖表格式不感知**：Flink 的 keyed state 在 TaskManager 本地磁盘，湖表格式（Iceberg / Paimon）只看到 sink 输出，看不到中间状态——一旦重启 / 升级，状态恢复要靠 savepoint，与湖的 snapshot 体系脱节。

**流批统一的三条路径**：

| 路径 | 流侧 | 批侧 | 契约 | 优点 | 局限 |
|---|---|---|---|---|---|
| **A. Paimon changelog → Iceberg snapshot** | Flink + Paimon | Spark / Trino + Iceberg | 通过 XTable 转换 | Paimon 流友好、Iceberg BI 友好 | 转换有延迟（分钟级） |
| **B. Flink + Iceberg v3 deletion vector** | Flink 直接写 Iceberg | Spark / Trino 读同一份 Iceberg | deletion vector 表达 row-level update | 真正"一份数据" | Flink 写 Iceberg row-level update 仍是新特性 |
| **C. Spark Structured Streaming + Iceberg** | Spark 微批写 Iceberg | Spark 批读同一份 Iceberg | snapshot + micro-batch | 单引擎栈简单 | micro-batch 延迟秒级 |

**湖原生流存储 · Fluss（2024）**：进一步把 broker（Kafka）、流处理 state backend（Flink）、湖冷存储（Paimon）折叠为单一底层——把"流到批"的衔接从外部链路变成内部机制，让数据从写入到可查的时间从分钟级压到秒级 `[apache-fluss__home]`。Flink 2.0（2024）引入 **Disaggregated State Management** `[vldb__disaggregated-state-management-flink-2]`，把 state 从 TaskManager 本地解耦到远端——解决扩缩容痛点。

#### 0.6 跨模式对比 · 五种执行模式的优劣矩阵

把演进史里的所有执行模式放在一起，按业务关心的维度对比：

```
                            响应延迟         吞吐量          状态/容错            生态成熟度          典型 workload
─────────────────────────────────────────────────────────────────────────────────────────────────────────────────
1. MapReduce 批            小时-天         极高            任务级重试           成熟（已退出主流）   历史 ETL、回填
2. Spark 批（RDD/DATA）    分钟-小时       极高            RDD lineage          极成熟              T+1 ETL、ML 训练
3. MPP 交互式（Trino）     亚秒-分钟       中              查询级（无状态）      成熟                BI 查询、联邦
4. 嵌入式（DuckDB）        毫秒-秒         低（单机）       进程内               成熟                本地探索、CI
5. 微批流（Spark SS）      秒-分钟         高              micro-batch + state  成熟                准实时 ETL、CDC 入湖
6. event-at-a-time（Flink）毫秒-秒        高              checkpoint + state   成熟                实时风控、CEP、CDC
─────────────────────────────────────────────────────────────────────────────────────────────────────────────────
```

各模式的根本权衡：

| 维度 | (1) MR 批 | (2) Spark 批 | (3) MPP | (4) DuckDB | (5) Spark 微批 | (6) Flink 流 |
|---|---|---|---|---|---|---|
| **数据边界** | 有界 | 有界 | 有界 | 有界 | 无界（按批切） | 无界 |
| **延迟下界** | 分钟 | 分钟 | 亚秒 | 毫秒 | trigger 间隔（秒级） | 毫秒 |
| **吞吐** | 高 | 极高 | 中 | 低 | 高 | 高 |
| **状态** | 无（落盘） | 中间结果内存 + lineage | 无 | 无（进程内） | 微批间维护 | 持续维护（keyed/operator） |
| **容错粒度** | task | partition | query | 进程 | 微批 | checkpoint |
| **运维复杂度** | 中 | 中 | 中 | 极低 | 中 | 高（state + checkpoint） |
| **典型场景** | 历史 ETL | T+1 ETL + ML | BI 联邦 | 本地探索 | 准实时 ETL | 实时风控 + CDC |
| **不擅长** | 实时 / ML 迭代 | 亚秒响应 | 大表写入 / 流 | 大规模分布式 | 亚秒 / 复杂 state | 大规模批扫描 / 简单 BI |

**从对比表能读出的三条选型规律**：

1. **延迟与吞吐是一对权衡**：Flink 流把延迟压到毫秒，但代价是状态运维 + checkpoint 调度；Spark 批吞吐极高但牺牲了延迟。架构师不要"既要又要"——亚秒响应的实时风控必须接受 Flink 运维成本，TB 级 ETL 必须接受分钟级延迟。
2. **状态是流处理的根本复杂度来源**：MapReduce / Trino / DuckDB 都没有"持续维护的状态"，所以运维简单；Flink / Spark SS 有状态，所以扩缩容、版本升级、checkpoint 调度都是工程负担。Fluss / Flink 2.0 解耦状态后端本质是在解决这个根本复杂度。
3. **没有"最好"的执行模式，只有"匹配"的执行模式**：典型湖仓会用 (2) Spark 跑 ETL 入 Iceberg、(3) Trino 提供 BI 查询、(4) DuckDB 让数据科学家本地探索、(6) Flink + Kafka 做 CDC 入湖——四种模式各管一段，靠湖表格式（Iceberg / Paimon）做契约衔接。表格式是契约，引擎是可替换的实现。

#### 0.7 流批统一的两个层次（选型时要看清）

"流批统一"在工业界有两层含义，必须分清——选型时常被混淆：

1. **API 统一**：同一套 API / SQL 既能跑批也能跑流（Flink DataStream + Table API、Spark DataFrame）。这是"开发体验"的统一——同一段代码两种跑法。
2. **执行统一**：同一个引擎用同一个执行模型跑批和流（Flink 2.0 DataSet 废弃后，批是 bounded stream 的特例）。这是"运行时"的统一——批和流走同一套算子、同一套调度、同一套容错。

Spark Structured Streaming 是"API 统一 + 执行不统一"——DataFrame API 一致，但 micro-batch 模型与批模型在调度细节上仍有差异；Flink 2.0 是"API 统一 + 执行统一"——批真的就是 bounded stream。架构师在选型时要看是哪一层统一，不要把 API 统一误读为执行统一。

---



### 一、批查询引擎：四个生态位

数据湖上的批查询引擎不是"哪个最好"，而是"四个生态位"——重型 ETL、联邦交互式 BI、嵌入式单节点加速、表格式即引擎的"无引擎"派。下表先给出定位，再逐个深挖。

| 引擎 | 生态位 | 进程模型 | 执行模型 | 与湖表格式集成 | 典型场景 |
|---|---|---|---|---|---|
| Spark | 重型 ETL / 大规模批 | Driver + Executor（多 JVM） | DAG / micro-batch / Catalyst | 原生 Iceberg / Delta / Hudi / Paimon / Lance | T+1 ETL、ML 训练读取、回填 |
| Trino / Presto | 联邦交互式 BI | Coordinator + Worker | MPP / exchange-based / 向量化 | Iceberg / Delta / Hudi / Hive connector | BI 交互查询、跨源联邦 |
| DuckDB | 嵌入式单节点 | 单进程嵌入式 | 向量化 / morsel-driven | Parquet / Iceberg / Delta extension | 数据科学家本地探索、CI 查询 |
| DuckLake | "无引擎派" | 借用任意 SQL DB 做 catalog | metadata 全部进 SQL DB | Parquet 文件 + SQL DB 元数据 | 单机湖仓、轻量元数据治理 |

#### 1.1 Spark · 重型 ETL 与 DAG 引擎

**定位**：批处理主力。Spark 起源于 UC Berkeley AMPLab 2009 年的项目，2013 年捐给 Apache 软件基金会，至今稳定版本为 4.1.x（2026-05-21 发布）`[wikipedia__apache-spark]`。Spark 在湖上的角色由三件事定义：Catalyst 优化器、Structured Streaming micro-batch、Spark Declarative Pipelines（SDP，4.1 引入）。

**进程模型**：Spark 应用以"Driver + Executor"多进程方式运行 `[apache-spark__cluster-overview]`：

```
┌──────────────────────────────────────────────────────────────┐
│                  Spark Driver (SparkContext)                  │
│   SQL / DataFrame ─► Catalyst ─► Optimized Plan ─► RDD DAG   │
│   DAGScheduler: 切 Stage ─► TaskScheduler: 派 Task            │
└────────────┬─────────────────────────────────────────────────┘
             │  stage 边界 = shuffle / 宽依赖
             ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│  Executor 1 (JVM)│  │  Executor 2 (JVM)│  │  Executor N (JVM)│
│  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────────┐  │
│  │ TaskThread │  │  │  │ TaskThread │  │  │  │ TaskThread │  │
│  │ TaskThread │  │  │  │ TaskThread │  │  │  │ TaskThread │  │
│  ├────────────┤  │  │  ├────────────┤  │  │  ├────────────┤  │
│  │ BlockMgr   │  │  │  │ BlockMgr   │  │  │  │ BlockMgr   │  │  ← cache / shuffle block
│  │ (mem/disk) │  │  │  │ (mem/disk) │  │  │  │ (mem/disk) │  │
│  └────────────┘  │  │  └────────────┘  │  │  └────────────┘  │
└──────────────────┘  └──────────────────┘  └──────────────────┘
        ▲                       ▲                       ▲
        └─────────── 集群管理器：Standalone / YARN / Kubernetes ────┘
```

Driver 内三件套：`SparkContext`（入口）+ `DAGScheduler`（按 shuffle 把 DAG 切成 Stage）+ `TaskScheduler`（把 Task 派给 Executor）。每个应用独占自己的 Executor 进程，进程内多线程跑 Task，BlockManager 管理 cache 与 shuffle block `[apache-spark__cluster-overview]`。Executor 全程常驻——应用结束才销毁，因此应用间数据无法直接共享，必须落到外部存储。

**执行模型**：Spark 的核心抽象是 **RDD（resilient distributed dataset）**——一个不可变、分布式、可重建的多集合，通过 lineage（血缘）实现容错 `[wikipedia__apache-spark]`。DataFrame / Dataset API 在 RDD 之上提供结构化视图；Spark SQL 把 SQL / DataFrame 翻成物理执行计划，最终都落到 RDD transformation。运行时把作业建模为 **DAG**：节点是 RDD，边是 transformation，宽依赖（shuffle）切分 Stage，每个 Stage 内的 task 数 = partition 数。

DAG → Stage → Task 的层次是 Spark 调度的根：

| 层次 | 含义 | 触发 |
|---|---|---|
| Job | 一个 action（save / collect）触发一个 Job | RDD action |
| Stage | Job 内按 shuffle 边界切成多个 Stage | DAGScheduler |
| Task | Stage 内按 partition 切成多个 Task，每个 Task 处理一个 partition | TaskScheduler |

容错靠 **lineage**：某个 Executor 失败、某段 RDD 丢失，Driver 重放该 RDD 的 transformation 链重建丢失的 partition，无需重启整个作业 `[wikipedia__apache-spark]`。这是 RDD"resilient"的语义。

**优化器**：Spark SQL 用 **Catalyst**——一个基于规则（RBO）+ 代价（CBO）的查询优化器，能把 SQL / DataFrame 翻成物理执行计划 `[wikipedia__apache-spark]`。Catalyst 的处理链：

```
SQL / DataFrame
   │  Unresolved Relation
   ▼
Analyzer  ──►  Resolved Plan       （catalog 绑定 schema）
   │
Optimizer  ──►  Optimized Plan     （谓词下推 / 列裁 / 常量折叠 / 谓词推断）
   │
Physical Planner ──►  Physical Plan  （选 join 策略 / shuffle / broadcast）
   │
Codegen  ──►  WholeStageCodegen      （把算子融合成一段 Java 字节码）
   │
RDD DAG
```

Catalyst 的两条关键能力与湖表格式直接相关：

- **谓词下推**：把 `WHERE ts >= '2026-06-01'` 推到 Iceberg source，让 source 决定跳过哪些 manifest / data file；
- **列裁**：只读 SELECT 中出现的列，对 Parquet/ORC 列存直接生效。

Spark 3.x 引入 **AQE（Adaptive Query Execution）**——运行时根据已完成的 Stage 统计动态调整后续 Stage（如把 sort-merge join 改成 broadcast join、合并小 partition、split skewed partition）。这是 Catalyst 静态优化之外的自适应补丁。

**湖表集成面**：Spark 通过 `DataSourceV2` 走 `IcebergSource`，能直接读 Iceberg metadata 中的 manifest 做分区裁剪 + 文件级裁剪，避免全表扫描。下推链路：

```
┌──────────────────────────────────────────────────────────────┐
│                  Spark Driver (Catalyst)                      │
│   SQL  →  Unresolved Plan  →  Optimized Plan  →  RDD DAG     │
└────────────┬─────────────────────────────────────────────────┘
             │  pushdown: partition filter / predicate / columns
             ▼
┌──────────────────────────────────────────────────────────────┐
│        Iceberg REST Catalog  /  Hive Metastore                │
│   metadata.json → manifest-list → manifest → data file       │
└────────────┬─────────────────────────────────────────────────┘
             │  scan task file-path list
             ▼
┌──────────────────────────────────────────────────────────────┐
│         Spark Executors  (Parquet/ORC readers)                │
│   columnar read → vectorized proc → shuffle → write          │
└──────────────────────────────────────────────────────────────┘
```

Catalyst 把谓词下推到 `IcebergSource`，source 读 manifest 的 partition summary + data file 统计做裁剪，最终只把需要的 file-path 列表发给 Executor。Spark 在湖上还有两条附加能力是 Flink 没有的：**hidden partitioning**（按 `days(ts)` 分区但 SQL 写 `WHERE ts >= ...`，Catalyst 自动翻译）和 **computed column**（建表时声明派生列）。Structured Streaming 以 micro-batch 模型工作——trigger 间隔到了，把新到的数据作为一个 batch 跑一遍 DataFrame，结果原子写入 Iceberg。Spark 4.x 的 Real-Time Mode (RTM) 试图把端到端延迟压到亚秒，但仍然不是 event-at-a-time `[wikipedia__apache-spark]`。

#### 1.2 Trino / Presto · 联邦查询与 MPP

**定位**：联邦交互式 BI。Trino（前身 Presto）的设计目标是"query large data sets distributed over one or more heterogeneous data sources"——典型的 MPP / exchange-based 架构，coordinator 负责解析、优化、调度，worker 负责执行，中间结果通过 exchange 在 worker 间流转 `[trino__overview]`。Meta 在 ICDE 2019 / SIGMOD 2023 论文里把"SQL on everything"作为 Presto 的核心定位 `[facebook__presto-sql-on-everything-icde-2019]` `[meta__presto-decade-sql-analytics-sigmod-2023]`。

**进程模型**：

```
┌──────────────────────────────────────────────────────────────┐
│                  Coordinator                                   │
│   SQL  →  Parser  →  Logical Plan  →  Optimizer  →  Physical │
│   Stage/Fragment 切分 ─► 调度到 Worker                          │
└────────────┬─────────────────────────────────────────────────┘
             │  Fragment 调度 + exchange 数据流
             ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│  Worker 1 (JVM)  │  │  Worker 2 (JVM)  │  │  Worker N (JVM)  │
│  Task × N        │  │  Task × N        │  │  Task × N        │
│  向量化执行       │  │  向量化执行       │  │  向量化执行       │
└──────────────────┘  └──────────────────┘  └──────────────────┘
        ▲                       ▲                       ▲
        └────────── exchange（shuffle / broadcast）──────────┘
```

Coordinator 把查询切成多个 **Fragment**（stage 的等价物），每个 Fragment 在多个 Worker 上跑多个 Task；Fragment 之间通过 **exchange** 传递数据——这是 Trino MPP 的本质特征，区别于 Spark 的"shuffle 落盘 + 下游 stage 拉"模型。Presto 与 Trino 的分叉（2020 年）后，社区有 PrestoDB（Meta 主导）与 Trino（原班人马）两条线。湖上集成文档 Trino 更完整。

**执行模型**：MPP + 向量化。每条 Task 内部按 **morsel-driven** 调度——把输入切成小块（morsel），算子在 morsel 间 pipeline 执行，避免一次拉一大块到内存。这与 Spark 的"一个 Task 跑完一个 partition"形成对照——Trino 的并发度由 morsel 数决定，不受 partition 数约束。

**优化器**：Trino 用基于代价的优化器（CBO），统计信息来自 connector（如 Iceberg 的 manifest / file 统计）。Optimizer 决定 join 顺序、join 策略（broadcast vs distributed）、聚合是否分布化。Trino 不做 Catalyst 那种 RBO/CBO 分层，所有规则都在 cost 模型下统一排序。

**湖表集成面**：通过 **Connector SPI**——每个数据源（Iceberg / Delta / Hudi / Hive / object storage / MySQL / Kafka）实现一个 connector `[trino__overview]`。这是 Trino 联邦能力的根——同一个 SQL 可以 join 跨源。Iceberg connector 直接读 metadata.json + manifest，做分区裁剪 + 谓词下推 + 列裁。**限制**：Trino 设计哲学是"读为主"，写入能力有限；湖上的回填、合并还是 Spark 的事。交互式延迟优先于吞吐——不适合跑 100 TB 的 ETL，但适合亚秒到几十秒级的 BI 查询。

#### 1.3 DuckDB · 嵌入式向量化

**定位**："OLAP 的 SQLite"——嵌入式、单进程、零部署。DuckDB 由荷兰 CWI 研究组开发，特性被官方文档概括为 Simple / Portable / Feature-Rich / Fast / Extensible / Free / Thoroughly Tested 七条 `[duckdb__why-duckdb]`。

**进程模型**：无 server 进程，编译产物是单一 header + 单一 cpp 文件（amalgamation），直接嵌入宿主进程；可直接读 Pandas DataFrame 而无需拷贝 `[duckdb__why-duckdb]`。DuckDB 在湖上的位置很清晰：**单节点加速、本地探索、CI 查询、数据科学家 notebook 内查询**。它不与 Spark / Trino 竞争分布式场景，而是替代"先用 Spark 跑一段 Python 才能看 schema"的工作流。

```
┌────────────────────────────────────────────────────┐
│  宿主进程（Python / R / CLI / notebook）             │
│  ┌──────────────────────────────────────────────┐  │
│  │  DuckDB embedded engine                       │  │
│  │  Parser → Optimizer → Vectorized Executor    │  │
│  │  Storage / Parquet Reader / Iceberg ext       │  │
│  └──────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────┘
```

**执行模型**：**columnar-vectorized**——查询仍是解释执行，但一次处理一个"vector"（典型 2048 行），大幅摊薄逐行的调度开销。受 MonetDB/X100 启发 `[duckdb__why-duckdb]`。与 PostgreSQL / SQLite 的逐行模型相比，OLAP 查询能快一个数量级。MVCC 由定制化的批量优化并发控制实现，提供 ACID 事务 `[duckdb__why-duckdb]`。

**优化器**：DuckDB 用基于规则的优化器 + 部分代价估算（join 顺序、filter 下推到 Parquet reader）。优势在于向量化执行引擎本身——优化器相对简单，但执行效率高。

**湖表集成面**：Parquet、JSON、ICU、HTTP(S)/S3、Iceberg、Delta 都是 extension 形式 `[duckdb__why-duckdb]`。DuckDB 的 Iceberg extension 和 Delta extension 让它可以直接 `SELECT * FROM read_iceberg(...)` 而无需起一个集群。下推能力：filter 下推到 Parquet row group 级、列裁、statistics 利用。

#### 1.4 DuckLake · "表格式折回 SQL DB"

**定位**：DuckDB 团队 2024 年提出的"反湖表格式"设计——其 manifesto 直白地指出：Iceberg / Delta 早期为了避免依赖数据库而把元数据塞进 blob store，但实际部署最终都加了 catalog service（用数据库做单行版本号管理），却没回头修正文件层级的设计妥协 `[ducklake__manifesto]`。

**架构**：双层分离。数据文件留在开放格式（Parquet）和对象存储上——保证可扩展性、避免锁定；所有元数据搬进一个标准 SQL DB——catalog、snapshot、schema、file 列统计、表列统计都做成几张关系表，所有"表操作"翻译成对这几张表的纯 SQL 事务 `[ducklake__manifesto]` `[ducklake__spec-introduction]`。

```
┌────────────────────────────────────────────────────┐
│  任意 SQL DB（Postgres / SQLite / DuckDB / ...）    │
│  ┌──────────────────────────────────────────────┐  │
│  │  ducklake_data_file                          │  │  ← 元数据表
│  │  ducklake_table_stats                        │  │
│  │  ducklake_table_column_stats                 │  │
│  │  ducklake_file_column_statistics             │  │
│  │  ducklake_snapshot                           │  │
│  │  ducklake_snapshot_changes                   │  │
│  └──────────────────────────────────────────────┘  │
└────────────────────┬───────────────────────────────┘
                     │  file path 引用
                     ▼
┌────────────────────────────────────────────────────┐
│  对象存储（S3 / GCS / Azure / 本地）                 │
│  ┌──────────────────────────────────────────────┐  │
│  │  Parquet 数据文件                             │  │  ← 数据文件
│  └──────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────┘
```

写入一次 `INSERT INTO demo VALUES (42), (43);` 在 catalog DB 内对应一个事务：往 `ducklake_data_file` 插 Parquet 路径、往 `ducklake_table_stats` 更新行数、往 `ducklake_table_column_stats` 更新 min/max、往 `ducklake_file_column_statistics` 写文件级统计、往 `ducklake_snapshot` 创建新 snapshot 行、往 `ducklake_snapshot_changes` 记变更原因 `[ducklake__manifesto]`。

**与 Iceberg/Delta 的对比**：

| 维度 | Iceberg / Delta | DuckLake |
|---|---|---|
| 元数据存储 | blob 上的 manifest 文件 + catalog 单行版本 | SQL DB 内的多张关系表 |
| 元数据访问 | 多次 HTTP round trip | 一次 SQL 查询 |
| 元数据事务 | OCC + 重试 | SQL DB 的事务（Postgres 也能上千 TPS）|
| Snapshot 数量 | 受小文件数量约束 | 元数据只是几行，可支持百万级 |
| 实现复杂度 | 需要独立 catalog 服务 | 任意 ACID SQL DB 都能做 |
| 与生态契合 | 已是事实标准 | 仍是 DuckDB 周边生态 |

DuckLake 的现实意义不在于"替代 Iceberg"，而在于：**给那些已经在用 Postgres / Snowflake / BigQuery 的团队，提供了一个不需要再起 catalog 服务的轻量湖表格式**。它也印证了一个趋势：catalog 数据库化、数据文件 Parquet 化，是行业收敛方向（BigQuery 用 Spanner、Snowflake 用 FoundationDB 做元数据 `[ducklake__manifesto]`）。

### 二、流计算引擎：四层流图

数据湖的"流"侧不是单一引擎，而是四层叠加：消息队列 → 流式存储 → 流处理 → 流批契约。下图给出整体拓扑：

```
┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│  Kafka /     │   │  Fluss       │   │  CDC 源       │
│  Redpanda    │   │ (broker +    │   │ (Debezium /  │
│ (消息队列)    │   │  KV + 状态)  │   │  Flink CDC)  │
└──────┬───────┘   └──────┬───────┘   └──────┬───────┘
       │                   │                  │
       ▼                   ▼                  ▼
┌──────────────────────────────────────────────────────┐
│            Flink（流处理 / 状态后端 / checkpoint）        │
└──────────────────────┬───────────────────────────────┘
                       │  sink
                       ▼
┌──────────────────────────────────────────────────────┐
│      Paimon / Iceberg / Hudi  （湖表格式 sink）         │
└──────────────────────────────────────────────────────┘
```

#### 2.1 Flink · event-at-a-time 与 Chandy-Lamport

**定位**：Apache Flink 是分布式流处理框架，2014 年从 Stratosphere 项目孵化，2014 年 12 月成为 Apache 顶级项目。Flink 的核心定位是"event-at-a-time"的流引擎，与 Spark 的 micro-batch 形成对照——后者天然以批为单位，前者天然以事件为单位 `[wikipedia__apache-flink]`。

**进程模型**：

```
┌──────────────────────────────────────────────────────┐
│              JobManager (Dispatcher + ResourceManager)│
│   JobGraph → ExecutionGraph → 调度 Task 到 TaskManager │
│   CheckpointCoordinator: 周期性发起 barrier             │
└────────────┬─────────────────────────────────────────┘
             │  barrier 流向 + task 调度
             ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│ TaskManager 1    │  │ TaskManager 2    │  │ TaskManager N    │
│  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────────┐  │
│  │ Task Slot  │  │  │  │ Task Slot  │  │  │  │ Task Slot  │  │
│  │ (Operator) │  │  │  │ (Operator) │  │  │  │ (Operator) │  │
│  │ State      │  │  │  │ State      │  │  │  │ State      │  │  ← keyed / operator state
│  │ Backend    │  │  │  │ Backend    │  │  │  │ Backend    │  │  ← heap / RocksDB
│  └────────────┘  │  │  └────────────┘  │  │  └────────────┘  │
└──────────────────┘  └──────────────────┘  └──────────────────┘
        ▲                       ▲                       ▲
        └────── 持久化 checkpoint 写到 HDFS / S3 ─────────┘
```

JobManager 把 JobGraph 转 ExecutionGraph 后调度，每个 Task 在 TaskManager 的 Task Slot 内运行，State Backend 跟着 Task 走。CheckpointCoordinator 周期性向 source 注入 barrier，barrier 随流流向下游，每个算子在 barrier 处对齐后做状态快照。

**执行模型**：**event-at-a-time** dataflow。Flink 程序由"流 + transformation"构成——"a stream is a (potentially never-ending) flow of data records, and a transformation is an operation that takes one or more streams as input and produces one or more output streams" `[wikipedia__apache-flink]`。这与 Spark 的 micro-batch 根本不同：Flink 不"凑批"，每来一条事件就触发算子，端到端延迟可压到毫秒级。

Flink 2.0 起 DataSet API 已废弃，DataStream API 与 Table API / SQL 都能跑 bounded 与 unbounded 数据；批是流的特例 `[wikipedia__apache-flink]`。Table API / SQL 走 **Apache Calcite** 优化器——把关系代数算子翻成 DataStream 程序 `[wikipedia__apache-flink]`。

**优化器与容错**：

- **状态管理**：Flink 的 state backend（heap / RocksDB）+ operator state + keyed state 是流处理区别于批的根本——窗口聚合、join、CDC 都依赖状态。Keyed state 按 key 分片存在 TaskManager，operator state 按 parallel subtask 分片。
- **Checkpoint**：基于 **Chandy-Lamport 分布式快照算法**——异步周期性 snapshot 状态与源 offset，失败时回放，实现 exactly-once `[wikipedia__apache-flink]` `[apache-flink__checkpointing]`。核心机制是 **barrier**：CheckpointCoordinator 向 source 注入一个 barrier 标记，barrier 随事件流流向下游；每个算子在 barrier 到达时：
  1. 暂停处理新事件（或对齐多个上游的 barrier）；
  2. 异步把当前 state 写到持久存储（HDFS / S3）；
  3. 把 barrier 转发到下游。
  
  所有算子的 state snapshot 组成一个全局一致的快照——失败时从最近 checkpoint 恢复 source offset + state，重放这段事件，达到 exactly-once 语义 `[apache-flink__checkpointing]`。Flink 2.0 引入新的 state backend 与 **Disaggregated State Management**（VLDB 论文 `[vldb__disaggregated-state-management-flink-2]`），把 state 从 TaskManager 本地存储解耦到远端，便于扩缩容。
- **Savepoint**：手动触发的 checkpoint，用于版本升级、并行度变更 `[wikipedia__apache-flink]`。与 checkpoint 区别：checkpoint 是自动周期性、面向失败恢复；savepoint 是手动触发、面向作业升级。
- **Watermark**：event-time 处理的核心——一个单调递增的时间戳标记，告诉算子"小于该时间戳的事件不会再来了"，从而触发窗口聚合。这是 Flink 处理乱序事件的根本机制。
- **Flink CDC**：2024 年 Flink Forward 宣布 Flink CDC 进入主线，支持 YAML 声明式 CDC 流，进一步降低入湖门槛 `[wikipedia__apache-flink]`。

**湖表集成面**：Flink 与 Iceberg 的集成（`flink-iceberg` 模块）支持：DataStream / Table API 写入；`INSERT INTO` / `INSERT OVERWRITE`（仅批模式）；从历史 snapshot 增量流读；branch 写入 `[apache-flink__iceberg-connector]`。**限制**：Flink 不支持创建带 hidden partitioning 的 Iceberg 表，也不支持 computed column `[apache-flink__iceberg-connector]`——这两个是 Spark 独有的能力，迁移时要注意。

#### 2.2 Fluss · 流式存储与 Paimon 协同

**定位**：Apache Fluss（Incubating）是 2024 年出现的新项目，定位是"open-source, lakehouse-native streaming storage"——把消息 broker、在线 KV store、流处理 state backend、湖冷存储折叠为单一底层 `[apache-fluss__home]`。

**架构**：

```
┌──────────────────────────────────────────────────────────────┐
│                  Coordinator Server                            │
│   分区分配 / TabletServer 调度 / Tiering 调度                  │
└────────────┬─────────────────────────────────────────────────┘
             │
             ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│  TabletServer 1  │  │  TabletServer 2  │  │  TabletServer N  │
│  ┌────────────┐  │  │  ┌────────────┐  │  │  ┌────────────┐  │
│  │ Log Tier   │  │  │  │ Log Tier   │  │  │  │ Log Tier   │  │  ← 流式 log（亚秒可见）
│  │  (Hot)     │  │  │  │  (Hot)     │  │  │  │  (Hot)     │  │
│  ├────────────┤  │  │  ├────────────┤  │  │  ├────────────┤  │
│  │ PK Table   │  │  │  │ PK Table   │  │  │  │ PK Table   │  │  ← primary-key 表（lookup）
│  │  (Hot)     │  │  │  │  (Hot)     │  │  │  │  (Hot)     │  │
│  └────────────┘  │  │  └────────────┘  │  │  └────────────┘  │
└────────┬─────────┘  └────────┬─────────┘  └────────┬─────────┘
         │                     │                     │
         └──────────  Tiering Service ───────────────┘
                              │  周期归档
                              ▼
                 ┌──────────────────────────┐
                 │  Paimon / Iceberg / Lance │  ← 冷层（默认 Paimon）
                 │  (Cold Tier, 对象存储)    │
                 └──────────────────────────┘
```

- **热层（Hot Tier）**：Coordinator Server + Tablet Servers，提供日志流（log）和 primary-key 表，亚秒级新鲜度。
- **冷层（Cold Tier）**：通过 Tiering Service 把热层数据持续归档到 Iceberg / Paimon / Lance（Apache Paimon 是默认）。
- **读模式**：流读、批读、lookup join、union read（合并热层与冷层）。

Fluss 与 Paimon 的协同是关键：Fluss 解决"Kafka + Flink state + Paimon"三段式架构中"流到批"的衔接问题，把 broker 和 streaming state backend 合一，让数据从写入到可查的时间从分钟级压到秒级。**取舍**：Fluss 引入新的存储组件，团队需要承担其运维成本；它对已经在用 Kafka + Paimon 的团队价值最大，对纯批场景没有收益。

#### 2.3 Kafka / Redpanda · 消息队列与 CDC 入湖前置

**定位**：CDC 入湖前置缓冲。Kafka 由 LinkedIn 在 2011 年开源，是分布式 event store + stream-processing 平台。其核心设计是"分区有序的 append-only log + consumer group"——保留消息在持久 log 中，多个 consumer 可以按各自 offset 独立读 `[wikipedia__apache-kafka]`。2025 年 Kafka 引入 "Queues for Kafka"，增加 share group，让 consumer 数量可以超过分区数，弥补了传统 consumer group 下"过度分区"的痛点 `[wikipedia__apache-kafka]`。

**架构**：

```
┌──────────────────────────────────────────────────────────────┐
│                  Producer                                      │
│   (Debezium / Flink CDC / 应用)                                 │
└────────────┬─────────────────────────────────────────────────┘
             │  append
             ▼
┌──────────────────────────────────────────────────────────────┐
│              Kafka Cluster (Broker 集群)                       │
│   ┌──────────────────────────────────────────────────┐        │
│   │  Topic A                                          │        │
│   │   ├── Partition 0  [msg, msg, msg, ...]           │ ← 分区有序
│   │   ├── Partition 1  [msg, msg, msg, ...]           │   append-only log
│   │   └── Partition N  [msg, msg, msg, ...]           │        │
│   └──────────────────────────────────────────────────┘        │
└────────────┬─────────────────────────────────────────────────┘
             │  consumer group / share group (2025)
             ▼
┌──────────────────────────────────────────────────────────────┐
│       Consumer (Flink / Spark Streaming / 应用)                │
└──────────────────────────────────────────────────────────────┘
```

Kafka 在湖上的位置：**CDC 入湖前置缓冲**。Debezium / Flink CDC 把 OLTP 数据库的 binlog 推到 Kafka topic，再由 Flink / Spark Streaming 消费并写入湖表。这种模式的好处是解耦：上游 OLTP 不感知湖的存在，下游可以重放。

**Redpanda** 是 Kafka 协议兼容的 C++ 实现，主打 thread-per-core、无 JVM、云原生 tiered storage。其 Iceberg Topics 集成允许直接把 topic 数据以 Iceberg 表格式写入对象存储，跳过 Flink 这一层——`It is not possible to append topic data to an existing Iceberg table that is not created by Redpanda`，也就是说 Redpanda 自己充当 Iceberg 写入器 `[redpanda__about-iceberg-topics]`。这种设计适合"消息流 → 直接 BI 查询"的简单链路，但失去了 Flink 的状态计算能力。

### 三、流批统一的三条实现路径

流批统一是数据湖的核心承诺，但实现路径不止一条。下表对比三条主流路径：

| 路径 | 流侧 | 批侧 | 契约 | 优点 | 局限 |
|---|---|---|---|---|---|
| **A. Paimon changelog → Iceberg snapshot** | Flink + Paimon | Spark / Trino + Iceberg | 通过 XTable / Arrow 转换 | Paimon 流友好、Iceberg BI 友好，各取所长 | 需要表格式转换工具，延迟分钟级 |
| **B. Flink + Iceberg v3 deletion vector** | Flink 直接写 Iceberg | Spark / Trino 读同一份 Iceberg | deletion vector 表达 row-level update | 真正的"一份数据"，无需复制 | Flink 写 Iceberg 的 row-level update 仍是新特性，生产案例少 |
| **C. Spark Structured Streaming + Iceberg** | Spark 微批写 Iceberg | Spark 批读同一份 Iceberg | snapshot + micro-batch | 单引擎栈简单，与 Spark SQL/ML 一致 | micro-batch 延迟秒级到分钟级，不适合亚秒流 |

#### 3.1 路径 A：Paimon changelog → Iceberg snapshot

Paimon 设计上就是流表合一——manifest 文件同时记录 LSM data file 和 changelog file，从 snapshot 出发可以读到当前状态，从 changelog 出发可以读到增量变更 `[apache-paimon__basic-concepts]`。Flink 把 CDC / 聚合结果写入 Paimon 后，下游可以：
- **批读 Paimon**：直接 SQL 查询当前 snapshot。
- **流读 Paimon**：Flink 消费 changelog，做下游聚合或写走。

如果批侧生态（Doris / StarRocks / Trino）对 Iceberg 支持更好，可以用 Apache XTable（原 OneTable）做表格式互转——把 Paimon 的 snapshot 元数据投影成 Iceberg 的 metadata.json + manifest。代价是转换有延迟（分钟级），且不是所有 Paimon 特性都能无损映射到 Iceberg。

#### 3.2 路径 B：Flink + Iceberg v3 deletion vector

Iceberg v3 引入 deletion vector（位置删除向量，存于 Puffin 文件），让 row-level update 不再依赖 copy-on-write 全文件重写，也不依赖 equality delete 的查询时过滤。Flink + Iceberg v3 的路径是：Flink 把 CDC 事件流式写入 Iceberg，update/delete 通过 deletion vector 表达，批侧引擎（Spark / Trino / DuckDB）读 Iceberg 时按 vector 跳过被删行。

这条路径的诱人之处是"真正一份数据"——没有 Paimon 与 Iceberg 的转换延迟。但工程现实是：Flink 写 Iceberg 的 row-level update 路径在 Flink 社区仍是较新特性（截至 2026 年），生产案例不多，且 deletion vector 的 compaction / 清理需要额外调度。**适用场景**：批侧 BI 是主要负载、流侧延迟可接受秒级、且团队有 Iceberg 运维能力。

#### 3.3 路径 C：Spark Structured Streaming + Iceberg

这是"单引擎栈"路径——Spark 既是流也是批。Structured Streaming 以 micro-batch 模型工作：trigger 间隔到了，把新到的数据作为一个 batch 跑一遍 DataFrame，结果原子写入 Iceberg。Spark 4.x 的 Real-Time Mode 试图把延迟压到亚秒，但本质仍是 micro-batch `[wikipedia__apache-spark]`。

这条路径适合：
- 团队已经是 Spark 重度用户，不想引入 Flink。
- 流侧延迟可接受秒级（不是真正的实时风控）。
- 流和批的业务逻辑高度一致（同一段 DataFrame 代码两种跑法）。

**不适合**：要求 event-time + watermark + complex state 的流处理（如 CEP 模式匹配、超大 keyed state）——这些 Flink 的优势区 Spark 难以替代。

### 四、Spark vs Trino vs DuckDB 选型矩阵

下面这张矩阵给出选型决策的"骨架"。读者可以根据自己业务在三个维度（数据规模、延迟要求、运维预算）上的位置，判断该选哪个引擎或哪几个引擎组合。

```
                  数据规模 ──────────────────►
                  KB    MB    GB    TB    PB
           ┌─────┬─────┬─────┬─────┬─────┐
   亚秒    │DuckDB│DuckDB│Trino│Trino│  -  │
   秒级    │DuckDB│DuckDB│Trino│Trino│Spark│
   分钟级  │DuckDB│DuckDB│Trino│Spark│Spark│
   小时级  │  -  │  -  │Spark│Spark│Spark│
           └─────┴─────┴─────┴─────┴─────┘
   延迟要求 ▲
```

补充说明：

- **DuckDB** 在 KB-GB 量级是首选——嵌入式、零运维、向量化执行比 Trino 起集群便宜得多。
- **Trino** 在 GB-TB 量级、亚秒到分钟级延迟、跨源联邦场景是首选——MPP + connector 模型无替代。
- **Spark** 在 TB-PB 量级、分钟到小时级延迟、需要复杂 ETL / ML pipeline 是首选——Catalyst + DataFrame + MLlib 一体。
- **多引擎共存**是常态——典型湖仓会用 Spark 跑 ETL 入 Iceberg，Trino 提供 BI 查询，DuckDB 让数据科学家本地探索同一份 Iceberg。表格式是契约，引擎是可替换的实现。

## 陷阱与边界

1. **"流批统一"不等于"流批性能相同"**。Flink 流读 Paimon changelog 的吞吐和延迟，与 Spark 批读 Paimon snapshot 的吞吐，是两套不同的性能模型。架构师不要在选型阶段把"统一"误读为"性能对等"。

2. **Spark Structured Streaming 的 micro-batch 延迟不是"实时"**。即使 4.x 引入 Real-Time Mode，trigger interval 仍是延迟下界。把 Spark Streaming 用在要求亚秒级响应的实时风控场景，是常见的错位。

3. **Flink 写 Iceberg 的限制容易在迁移中才暴露**。Hidden partitioning 和 computed column 在 Flink 创建 Iceberg 表时不支持 `[apache-flink__iceberg-connector]`——如果业务依赖这两个特性，建表必须用 Spark，Flink 只能写入已存在的表。

4. **DuckDB 不是分布式引擎，不要硬撑**。把 DuckDB 当 Trino 用、试图让它扫 PB 级数据是徒劳。它的价值是单机加速和本地探索，分布式场景仍要交给 Spark / Trino。

5. **DuckLake 不解决"是否需要 catalog 服务"的问题，它把 catalog 服务变成了"任意 SQL DB"**。这降低了运维门槛，但也意味着 catalog DB 的可用性、备份、合规全部要团队自己承担——用 Postgres 做 DuckLake catalog 时，Postgres 的 RPO/RTO 就是湖表的 RPO/RTO。

6. **Fluss 不是 Kafka 替代**。Fluss 把 broker 和 streaming state backend 折叠，但其生态、连接器、运维工具远不如 Kafka 成熟。在 Kafka 已经稳定运行的团队，引入 Fluss 的边际收益要仔细计算。

7. **Redpanda Iceberg Topics 是简化链路，不是状态计算**。它适合"消息流 → 直接 BI 查询"的简单场景，但一旦需要流式聚合、join、CEP，仍要回到 Flink + Kafka 模式。

8. **表格式与引擎的"协议 vs 实现"边界要分清**。Iceberg spec 规定了 deletion vector 的语义，但具体引擎是否实现、是否走 vectorized reader、是否下推，是各自的选择。同一份 Iceberg 表在不同引擎下的扫描计划可能差一个数量级——架构师在选型时要看 engine 的 release notes，不要假设"支持 Iceberg = 性能对等"。

9. **Spark 的"RDD lineage"与 Flink 的"checkpoint"是两套不同的容错模型**。Spark 靠 lineage 重放丢失的 partition——适合批（数据已落盘）；Flink 靠 checkpoint 周期性快照 state——适合流（state 在内存 / RocksDB）。把 Spark 的容错思维套到 Flink 上会忽略 state 的运维成本；反过来会把 batch 的"失败重跑"误读为"必须做 checkpoint"。

10. **Trino 的"connector 联邦"对湖表格式有微妙影响**。同一个 SQL 跨 Iceberg + MySQL join 时，Trino 不会下推 join 到 MySQL，而是把 MySQL 数据拉到 worker 做内存 join——大表 join 时容易 OOM。架构师设计联邦查询时要看 EXPLAIN 确认下推边界。

## 参考文献

本地来源：

- `wikis/wikipedia__apache-spark.html` — Apache Spark 概览、Catalyst、Structured Streaming、SDP `[wikipedia__apache-spark]`
- `wikis/wikipedia__apache-flink.html` — Apache Flink 流批统一、checkpoint、savepoint `[wikipedia__apache-flink]`
- `wikis/wikipedia__apache-kafka.html` — Apache Kafka 分区 log、Queues for Kafka `[wikipedia__apache-kafka]`
- `docs/spark/apache-spark__cluster-overview.html` `[apache-spark__cluster-overview]` — Spark Driver/Executor/Stage/Task 模型
- `docs/spark/apache-spark__structured-streaming.html`、`docs/spark/apache-spark__sql-ref.html` — Spark SQL 与流文档
- `docs/trino/trino__overview.html` `[trino__overview]`、`docs/trino/trino__iceberg-connector.html` — Trino 联邦查询与 Iceberg connector
- `docs/flink/apache-flink__iceberg-connector.html` `[apache-flink__iceberg-connector]` — Flink + Iceberg 集成
- `docs/flink/apache-flink__checkpointing.html` `[apache-flink__checkpointing]`、`docs/flink/apache-flink__concepts.html` — Flink 状态与 checkpoint
- `docs/fluss/apache-fluss__home.html` `[apache-fluss__home]` — Apache Fluss 定位
- `docs/duckdb/duckdb__why-duckdb.html` `[duckdb__why-duckdb]` — DuckDB 设计哲学
- `docs/ducklake/ducklake__manifesto.html` `[ducklake__manifesto]`、`specs/ducklake/ducklake__spec-introduction.html` `[ducklake__spec-introduction]` — DuckLake manifesto 与 spec
- `docs/redpanda/redpanda__about-iceberg-topics.html` `[redpanda__about-iceberg-topics]` — Redpanda Iceberg Topics
- `docs/kafka/confluent__kafka-connect-overview.html` — Kafka Connect 入湖
- `docs/paimon/apache-paimon__basic-concepts.html` `[apache-paimon__basic-concepts]` — Paimon snapshot / changelog
- `papers/query-engines/usenix-nsdi__spark-rdd-zaharia-2012.pdf` — Spark RDD / lineage 论文
- `papers/query-engines/databricks__spark-sql-sigmod-2015.pdf` — Spark SQL / Catalyst 论文
- `papers/query-engines/facebook__presto-sql-on-everything-icde-2019.pdf` `[facebook__presto-sql-on-everything-icde-2019]`、`papers/query-engines/meta__presto-decade-sql-analytics-sigmod-2023.pdf` `[meta__presto-decade-sql-analytics-sigmod-2023]` — Presto / Trino 论文
- `papers/streaming/deb__apache-flink-stream-batch-single-engine.pdf` — Flink 流批统一论文
- `papers/streaming/vldb__disaggregated-state-management-flink-2.pdf` `[vldb__disaggregated-state-management-flink-2]` — Flink 2.0 解耦状态后端
- `papers/streaming/vldb__ursa-lakehouse-native-streaming-kafka.pdf` — Urska 论文（湖原生流存储参考）
- `papers/query-engines/apache__datafusion-sigmod-2024.pdf` — DataFusion 嵌入式查询引擎
- `papers/query-engines/duckdb__sigmod-2019-demo.pdf` — DuckDB SIGMOD demo
