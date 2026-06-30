# Spring Cloud 毫秒级高并发秒杀系统实战指南 (Ultimate Edition)

> ⚠️ **写在前面的话**
> 
> 本文档是该项目的**终极完整版说明书**。从项目背景、痛点分析，到微服务架构设计、中间件选型，再到每一行核心代码的深度剖析，最后到手把手的环境配置、启动指引和高并发压测实战，本文档力求做到**“保姆级”**的详尽。无论你是刚接触 Spring Cloud 的小白，还是希望掌握高并发秒杀架构的进阶开发者，只要耐心读完本文档，都将获得质的飞跃。

---

## 📖 目录 (Table of Contents)

1. [一、项目背景与痛点分析](#一项目背景与痛点分析)
2. [二、整体架构设计思路](#二整体架构设计思路)
3. [三、技术选型与版本依赖](#三技术选型与版本依赖)
4. [四、核心微服务模块拆解](#四核心微服务模块拆解)
5. [五、防超卖与高并发核心机制深度剖析](#五防超卖与高并发核心机制深度剖析)
6. [六、本地开发环境部署指南 (重点)](#六本地开发环境部署指南-重点)
7. [七、核心配置参数详解 (application.yml)](#七核心配置参数详解-applicationyml)
8. [八、项目启动全流程手把手教学](#八项目启动全流程手把手教学)
9. [九、RESTful API 接口文档与调用示例](#九restful-api-接口文档与调用示例)
10. [十、海量并发压测实战 (JMeter)](#十海量并发压测实战-jmeter)
11. [十一、常见报错排查与 FAQ](#十一常见报错排查与-faq)
12. [十二、生产环境部署建议与优化方向](#十二生产环境部署建议与优化方向)
13. [十三、全量核心源码解读附录](#十三全量核心源码解读附录)

---

## 一、项目背景与痛点分析

### 1.1 什么是秒杀系统？
在电子商务领域，秒杀（Seckill）是指商家在特定的时间点，放出极少量的超低价商品，吸引大量用户在同一时刻进行抢购的促销活动。例如：淘宝双十一零点抢购、12306 春节抢票、茅台抢购等。

### 1.2 普通系统的灾难
如果使用传统的电商下单流程（用户点击 -> 查询库存 -> 数据库扣减库存 -> 生成订单），在日常的 100 QPS (Queries Per Second) 流量下，系统运行得非常完美。
然而，一旦进入秒杀时刻，流量会在 1 秒内暴增 1000 倍甚至 10000 倍，达到 10万 QPS 甚至百万 QPS。此时，普通系统将面临以下三大毁灭性打击：

1. **数据库瞬间宕机 (Database Crash)**
   - PostgreSQL 等关系型数据库的连接池数量通常在几百到上千。10万个并发请求瞬间涌入，会直接耗尽数据库连接池。
   - 大量的 `UPDATE` 语句会导致严重的行级锁竞争，数据库 CPU 飙升至 100%，进而引发雪崩，拖垮整个站点的其他业务。

2. **严重的超卖现象 (Overselling)**
   - 假设库存只有 1 件。在极短的时间窗口内，有 100 个线程同时去数据库执行 `SELECT stock FROM table WHERE id = 1`。
   - 因为并发太快，这 100 个线程读到的库存都是 `1`。
   - 接着它们都去执行 `UPDATE stock = stock - 1`，结果库存变成了 `-99`。这就叫“超卖”。商家将面临巨大的资金损失和用户投诉。

3. **恶意黄牛与机器刷单 (Malicious Requests)**
   - 普通用户通过浏览器手动点击，1 秒钟最多点 3 次。
   - 黄牛通过编写脚本，1 秒钟可以向服务器发送 10000 次请求。如果不加限制，正常用户根本抢不到商品，活动失去了原本的营销意义。

### 1.3 破局之道：秒杀系统的核心哲学
为了解决上述灾难，秒杀系统设计必须遵循三大核心原则：
- **拦 (Intercept)**：在流量的最前线（网关层），将 99% 的无效流量、重复点击、黄牛脚本直接拦截掉，不让他们进入后端系统。
- **缓 (Cache)**：读多写少的场景，绝对不能让请求直接打到数据库。必须利用 Redis 这种基于内存、单线程极速的缓存中间件来抗住读压力，甚至用它来做初步的写（扣减库存）。
- **异 (Asynchronous)**：不要在用户请求的生命周期内去执行耗时的数据库插入操作。利用消息队列（MQ）将强一致性的同步调用，转化为最终一致性的异步处理，实现削峰填谷。

---

## 二、整体架构设计思路

基于上述哲学，本项目采用分层过滤的漏斗型架构设计。流量就像水流，经过层层筛网，最终到达数据库的只剩下那 1000 个真正的幸运儿。

### 2.1 漏斗型流量过滤模型

```mermaid
graph TD
    A[海量用户发起的 100,000 QPS 并发请求] -->|经过| B(网关层 Gateway + Sentinel)
    B -->|拦截 99% 的恶意与超限请求| C{仅 10,000 QPS 进入业务层}
    C -->|Redis 拦截| D[Redis 内存预扣库存 Lua 脚本]
    D -->|9,000 QPS 失败返回售罄, 仅 1,000 QPS 成功| E(RocketMQ 消息队列暂存)
    E -->|削峰填谷，每秒 200 TPS 匀速流出| F[(PostgreSQL 数据库异步落库)]
    F -->|最终只有 1000 笔订单写入| G[完美结束，无宕机无超卖]
```

### 2.2 架构层次详解
1. **统一网关层 (Spring Cloud Gateway)**
   - 职责：路由转发、协议转换、全局跨域处理。
   - 限流：集成 Sentinel，实施大坝级别的限流和单 IP 防刷。
2. **高速缓存层 (Redis)**
   - 职责：库存预热、拦截超过库存余量的请求。
   - 机制：单线程 Lua 脚本保证查与扣的绝对原子性。
3. **异步消息层 (RocketMQ)**
   - 职责：承接 Redis 扣减成功的有效请求，将其封装为消息并堆积在队列中。
   - 目的：斩断同步链路，让前端用户立刻收到“排队中”的响应，极大提升系统吞吐量。
4. **业务处理层 (Core Service)**
   - 职责：提供 HTTP 接口、包含业务幂等性校验、提供后台定时校对任务。
   - 消费者：缓慢消费 MQ 中的消息，执行最终的 PostgreSQL 落库。
5. **持久化层 (PostgreSQL)**
   - 职责：利用乐观锁（`WHERE stock >= 1`）做最后一道防线，并记录最终不可篡改的订单数据。

---

## 三、技术选型与版本依赖

本项目全部采用截至 **2026 年最新、最稳定、最适配** 的微服务技术栈底座。这种组合在生产环境中久经考验，彻底杜绝了组件间版本不兼容导致的莫名其妙的 Error。

### 3.1 核心框架版本矩阵
| 组件类别 | 具体技术选型 | 版本号 | 选择原因与特性说明 |
|---|---|---|---|
| 语言底座 | **Java** | `17` / `21` | Spring Boot 4.x 的最低要求是 Java 17，推荐使用 LTS 版本。 |
| 核心框架 | **Spring Boot** | `4.0.7` | 最新稳定版，全面拥抱 Jakarta EE，底层性能大幅提升。 |
| 微服务治理 | **Spring Cloud** | `2025.1.0` | 匹配 Boot 4.x 的最新 Cloud 分支。 |
| 阿里组件库 | **Spring Cloud Alibaba** | `2025.1.0.0` | 国内最强微服务生态，与上述双框架达到完美适配。 |

### 3.2 关键中间件与依赖库
| 中间件/库 | 版本号 | 职责说明 |
|---|---|---|
| **Nacos Discovery** | 包含于 SCA 2025 | 注册中心，负责微服务实例的注册、心跳检测与发现。 |
| **Spring Cloud Gateway**| `5.x` | 非阻塞响应式网关，支撑海量并发连接。 |
| **Sentinel** | `2.x` | 阿里巴巴开源的流量控制、熔断降级利器。 |
| **Redis** | `7.2+` | 多路复用，内存计算，本项目用其 Hash 结构存储库存。 |
| **RocketMQ Starter** | `2.3.1` | 阿里巴巴开源的高性能金融级消息队列，提供极其稳定的吞吐。 |
| **PostgreSQL** | `8.0+` | 关系型数据库，事务支持。 |
| **MyBatis-Plus** | `3.5.6` | 极大地简化了单表 CRUD 操作代码，内置众多好用插件。 |
| **Lombok** | `最新版` | 用注解消除 Java 中臃肿的 Getter/Setter 样板代码。 |

> 📌 **版本避坑指南**：
> Spring 生态的版本依赖非常严格。如果您试图在自己的其他项目中使用，**切记千万不要**随意混搭 Spring Boot 和 Spring Cloud 的版本。请始终参考本项目根 `pom.xml` 中的 `<dependencyManagement>` 块，那是官方经过千锤百炼的最佳兼容组合。

---

## 四、核心微服务模块拆解

为了在兼顾架构完整性的同时，又极大降低初学者的本地部署和测试门槛，本 Demo 在模块划分上做了一定的“融合”，将复杂的业务服务进行了合并。

```text
spring-cloud-seckill/                     [项目根目录]
│
├── pom.xml                               【全局依赖管理 POM】
│   # 统一定义所有子模块的 Spring Boot / Cloud 版本，消除版本冲突。
│
├── init.sql                              【数据库初始化脚本】
│   # 包含建库、建表语句，以及必须的商品库存初始测试数据。
│
├── README.md                             【本文档】
│
├── seckill-common/                       【公共组件模块】
│   │
│   ├── pom.xml                           # 仅引入基础的 Lombok 等工具包
│   └── src/main/java/com/smallyoung/seckill/common/model/
│       ├── SeckillResult.java            # API 统一返回体包装类 (包含排队状态等)
│       └── SeckillOrderMessage.java      # 跨进程传输的 DTO（在 MQ 中流转的实体）
│
├── seckill-gateway/                      【网关模块，端口：9000】
│   │
│   ├── pom.xml                           # 引入 Gateway, Sentinel, Nacos 依赖
│   ├── src/main/resources/application.yml# 网关路由配置，指向 nacos 中的 core-service
│   └── src/main/java/com/smallyoung/seckill/gateway/
│       ├── GatewayApplication.java       # 启动类
│       └── config/SentinelGatewayConfig.java 
│           # 【核心】网关层的限流规则硬编码配置处（防刷、并发拦截）
│
└── seckill-core-service/                 【核心业务模块，端口：9001】
    │
    ├── pom.xml                           # 引入 Web, Redis, RocketMQ, MP, PostgreSQL 依赖
    ├── src/main/resources/application.yml# 数据库、Redis、MQ 驱动和连接池配置
    └── src/main/java/com/smallyoung/seckill/core/
        ├── CoreApplication.java          # 启动类（包含定时任务与服务发现注解）
        ├── controller/SeckillController.java 
        │   # 暴露在外面的 RESTful 接口（发起抢购 / 查询结果 / 后台预热）
        ├── service/
        │   ├── SeckillService.java       # 【心脏】组织整个抢购链路的核心 Service
        │   ├── StockRedisService.java    # 专门与 Redis 打交道，执行 Lua 预扣
        │   └── OrderService.java         # 单纯用于生成 PostgreSQL 订单实体并写入
        ├── mq/SeckillOrderConsumer.java  # 【后台】默默监听 RocketMQ 的消费者类
        ├── task/StockSyncTask.java       # 定时扫描 Redis 与 PostgreSQL 对齐库存的兜底脚本
        ├── mapper/                       # MyBatis-Plus 的 Mapper 接口
        └── model/                        # 映射数据库表的实体类 (Order / Stock)
```

通过这种划分：
- `gateway` 作为盾牌，挡在最前面。
- `core-service` 作为大脑，处理一切复杂逻辑。
- `common` 作为血液，让数据对象在不同模块间自由穿梭。

---

## 五、防超卖与高并发核心机制深度剖析

这是本篇文档的技术精髓所在。如果你出去面试，面试官问你“如何设计一个秒杀系统”，你只需要把本章节的内容完整复述出来，就可以轻松拿到 Offer。

### 5.1 第一重防御：Sentinel 网关级漏桶与防刷
在秒杀的高峰期，最大的毒瘤是脚本黄牛。
在 `seckill-gateway` 的 `SentinelGatewayConfig` 中，我们做了两件事：
1. **防刷（防黄牛）**：使用 `GatewayParamFlowItem` 基于客户端 IP 提取限流维度。无论这个 IP 是正常人狂点，还是脚本并发，系统强制规定：**1 秒内同一个 IP 只能进 100 个请求**（压测为了方便设为100，真实生产建议设为 3~5）。多余的直接返回 HTTP 429。
2. **全局护城河**：限制整个 `/seckill/**` 路径的绝对 QPS。如果后端 Redis 和 MQ 集群的容量上限是 10 万 QPS，那网关就卡死 10 万。不管外面来了百万还是千万请求，只有 10 万能进门，保住了后方大本营绝对不会崩溃。

### 5.2 第二重防御：Redis Lua 脚本原子性绝对防超卖
流量进入 `core-service` 后，第一件事就是去 Redis 扣库存。
为什么不能用下面这种 Java 代码扣？
```java
// 错误示范：致命的超卖漏洞！
int stock = redis.get("stock"); // T1, T2 线程同时读到 stock = 1
if(stock > 0) {
    redis.set("stock", stock - 1); // T1, T2 都把 stock 设为了 0，相当于卖了 2 件商品！
}
```
因为网络通讯存在时间差，`get` 和 `set` 是两步独立的操作。
所以我们在 `StockRedisService.java` 中使用了 **Lua 脚本**。
由于 Redis 是**单线程**执行命令的，当它在执行一段 Lua 脚本时，整个世界都会为之停顿，任何其他命令都插不进来。这就保证了：查库存 -> 判断 -> 扣减，这三步在微观物理层面上是**绝对原子的**。
只要脚本返回成功，就说明这个用户抢到了唯一的名额，绝对不存在两个用户同时抢到一个库存的可能。

### 5.3 第三重防御：RocketMQ 削峰填谷斩断同步
用户在 Redis 抢到了名额，说明属于他的商品已经板上钉钉了。但是此时如果我们去执行 PostgreSQL 的 `INSERT`，用户就需要等待数据库响应。在海量并发下，PostgreSQL 必然卡顿，导致用户的 HTTP 请求超时，网关连接池耗尽。
所以，我们在 `SeckillService.java` 中使用了 `RocketMQTemplate.asyncSendOrderly`。
将请求打包成包裹，扔给邮局（MQ），然后**立刻回头**对用户说：“您抢到了，我们正在加急为您生成订单，请稍等。”
此时用户的 HTTP 线程立即释放，网关连接立刻空闲，系统吞吐量爆炸式增长。
而 MQ 的另一头，`SeckillOrderConsumer` 像一个老黄牛，不管信箱里堆了 10 万封信还是一百万封信，它就按照数据库能接受的速率（比如一秒处理 200 封），慢慢地拆信、写 PostgreSQL。这就是经典的**削峰填谷**。

### 5.4 第四重防御：PostgreSQL 乐观锁与幂等兜底
不怕一万，就怕万一。如果 Redis 宕机导致数据错乱，或者 MQ 发生了不可预知的重复投递怎么办？
1. **消费幂等**：消费者拿到消息第一件事，拿着 `requestId` 去 Redis 做 `SETNX`，如果失败，说明这条消息刚才已经处理过了，直接丢弃，防止创建两笔相同的订单。
2. **乐观锁兜底**：在写数据库扣减真实库存时，SQL 长这样：
   `UPDATE seckill_stock SET stock = stock - 1 WHERE sku_id = 1001 AND stock >= 1;`
   注意后面的 `AND stock >= 1`，这是 PostgreSQL 自身的行级锁保证。即使前面的所有防线全线崩溃，只要执行这条 SQL，数据库就绝对不会让库存变成负数。

### 5.5 数据一致性补偿
如果预扣了 Redis 库存，但在发消息给 MQ 时网络断了，发失败了怎么办？
在 `asyncSendOrderly` 的异常回调 `onException` 方法里，我们会立刻触发 `rollbackStock`，把刚扣掉的 Redis 库存原子性地加回来。保证不出现“名额少了，但是订单没生成”的少卖现象。
同时，后台静静地运行着 `StockSyncTask`，每 5 分钟巡视一圈，对比 Redis 和 PostgreSQL 的数据，发现不一致强行修复。

---

## 六、本地开发环境部署指南 (重点)

要将本项目在本地跑起来，您需要配置好相关的基础设施。本项目假设您已经具备 Java 后端开发的基本能力。

### 6.1 前置要求 (Prerequisites)
- **JDK**: JDK 17 或以上版本（推荐配置好 `JAVA_HOME` 环境变量）。
- **Maven**: 3.6.3 或以上版本，并配置好阿里云镜像加速。
- **IDE**: IntelliJ IDEA (推荐)。
- **各类中间件**: 您需要在本地启动 PostgreSQL, Redis, Nacos, RocketMQ。

### 6.2 中间件环境安装指引 (极简说明)
如果您本地没有安装，最快的方式是使用 Docker 启动它们，或者下载 Windows 绿色免安装版。

1. **PostgreSQL (必选)**
   - 默认端口：3306。
   - 用户名密码请在启动后确认，后续需填入 `application.yml` 中。
2. **Redis (必选)**
   - 默认端口：6379。
   - Windows 用户可下载 `Redis-x64-5.0.14.zip` 解压直接运行 `redis-server.exe`。
3. **Nacos (必选)**
   - 默认端口：8848。
   - 下载 Nacos 2.3.x 安装包，解压后在 `bin` 目录下，Windows 运行 `startup.cmd -m standalone`，Mac/Linux 运行 `sh startup.sh -m standalone`。
4. **RocketMQ (必选)**
   - 下载 RocketMQ 5.x，配置好环境变量 `ROCKETMQ_HOME`。
   - 启动 NameServer: 运行 `mqnamesrv` (默认端口 9876)。
   - 启动 Broker: 运行 `mqbroker -n localhost:9876`。
   - *(注：若觉得 RocketMQ 部署太重，但因代码强依赖，必须启动方可运行消费逻辑)*

### 6.3 初始化数据库数据
找到项目根目录下的 **`init.sql`** 文件。
打开您常用的数据库管理工具 (Navicat, DBeaver, DataGrip 等)，连接到本地 PostgreSQL，运行该脚本的全部内容。
成功后，您将看到：
- 创建了名为 `seckill_demo` 的数据库。
- 创建了 `seckill_stock` 和 `seckill_order` 两张表。
- `seckill_stock` 表中已经插入了一条 `sku_id = 1001`, `stock = 1000` 的初始数据。

---

## 七、核心配置参数详解 (application.yml)

在启动项目之前，**最最关键**的一步就是修改配置，让代码能够连上您本地的那些中间件。

### 7.1 seckill-gateway 配置
路径：`seckill-gateway/src/main/resources/application.yml`

```yaml
spring:
  application:
    name: seckill-gateway
  cloud:
    nacos:
      discovery:
        # 【修改此处】配置为您本地 Nacos 的真实地址和端口，默认为本地 8848
        server-addr: 127.0.0.1:8848
    gateway:
      routes:
        # 这个路由配置告诉网关：只要是以 /seckill 打头的请求，
        # 全部去找 Nacos 里注册名为 seckill-core-service 的服务
        - id: seckill-route
          uri: lb://seckill-core-service
          predicates:
            - Path=/seckill/**
    sentinel:
      transport:
        # 这是 Sentinel 控制台的地址，如果你没有启动控制台，可以留空或不管它。
        # 控制台仅用于可是化查看流控数据，不影响底层限流逻辑运行。
        dashboard: 127.0.0.1:9000
      scg:
        fallback:
          mode: response
          response-status: 429
          # 触发网关限流时，直接返回给前端的 JSON 字符串
          response-body: '{"code":429,"msg":"系统繁忙，请稍后重试"}'

server:
  # 网关对外暴露的端口
  port: 9000
```

### 7.2 seckill-core-service 配置
路径：`seckill-core-service/src/main/resources/application.yml`

```yaml
spring:
  application:
    name: seckill-core-service
  cloud:
    nacos:
      discovery:
        # 【修改此处】Nacos 地址
        server-addr: 127.0.0.1:8848
  data:
    redis:
      # 【修改此处】Redis 地址和端口。如果你设置了密码，请加上 password: xxx
      host: 127.0.0.1
      port: 6379
  datasource:
    # 【修改此处】确保库名是 seckill_demo，IP 和端口正确
    url: jdbc:mysql://127.0.0.1:3306/seckill_demo?useUnicode=true&characterEncoding=UTF-8&serverTimezone=Asia/Shanghai
    # 【修改此处】改成你本地 PostgreSQL 的真实账号密码
    username: root
    password: rootpassword
    driver-class-name: com.mysql.cj.jdbc.Driver
  
rocketmq:
  # 【修改此处】RocketMQ NameServer 的地址
  name-server: 127.0.0.1:9876
  producer:
    group: seckill-producer-group

server:
  # 核心业务服监听的真实内部端口（不对外公开，外部只能访问网关 9000）
  port: 9001
```

---

## 八、项目启动全流程手把手教学

当所有的中间件都在后台嗡嗡作响，并且 `application.yml` 中的密码、IP 统统修改完毕后，我们就可以正式启动项目了。

### 8.1 导入工程到 IDEA
1. 打开 IntelliJ IDEA，选择 `File` -> `Open`，选中项目根目录 `spring-cloud-seckill`。
2. 等待右下角 Maven 进度条走完，自动下载所有依赖包（可能需要几分钟，取决于您的网速）。

### 8.2 启动 Core 服务
1. 展开左侧项目树：`seckill-core-service/src/main/java/com/smallyoung/seckill/core/`
2. 找到 `CoreApplication.java`。
3. 右键点击它，选择 `Run 'CoreApplication.main()'`。
4. 观察控制台日志，如果没有报错，并打印出类似于 `Started CoreApplication in 5.34 seconds` 的字样，说明连接 PostgreSQL, Redis, RocketMQ 全部成功。

### 8.3 启动 Gateway 服务
1. 展开左侧项目树：`seckill-gateway/src/main/java/com/smallyoung/seckill/gateway/`
2. 找到 `GatewayApplication.java`。
3. 右键点击，选择 `Run 'GatewayApplication.main()'`。
4. 观察日志，确认 `Started GatewayApplication` 且 9000 端口被成功占用。

### 8.4 验证 Nacos 注册
打开浏览器，访问 `http://127.0.0.1:8848/nacos` (默认账密 `nacos/nacos`)。
在“服务列表”中，你应该能看到 `seckill-gateway` 和 `seckill-core-service` 两个服务已经绿油油地亮起，健康实例数均为 1。
至此，微服务群聚完毕，蓄势待发。

---

## 九、RESTful API 接口文档与调用示例

我们提供了一套完整的后段 API，您完全不需要写前端页面，用 `curl` 或者是著名的 Postman / Apifox / 各种浏览器插件 就可以跑通全流程。
所有请求都应该打给网关：`http://localhost:9000`

### 1. 运营后台动作：数据预热接口 (必须首先调用！)
**场景**：秒杀前 5 分钟，运营人员点击按钮，把数据库的真实可售库存同步到 Redis 内存中，给秒杀系统“上弹药”。不调这个接口，后面没法抢。

- **URL**: `/seckill/warmUp`
- **Method**: `POST`
- **Params**:
  - `skuId` (Long) - 商品ID，对应数据库里的 1001
  - `stock` (Integer) - 准备放出的库存量，如 1000

**cURL 测试命令**：
```bash
curl -X POST "http://localhost:9000/seckill/warmUp?skuId=1001&stock=1000"
```
**期望返回内容**：
```text
商品 1001 库存预热完成，数量：1000
```
*(此时如果你去打开 Redis 客户端，会看到生成了一个 `seckill:stock:1001` 的 Hash 结构)*

### 2. 用户动作：发起秒杀抢购接口
**场景**：零点零分零秒，成千上万的用户疯狂点击抢购按钮，前端向后端狂发这个请求。

- **URL**: `/seckill/do`
- **Method**: `POST`
- **Params**:
  - `userId` (Long) - 发起抢购的用户的唯一标识
  - `skuId` (Long) - 商品ID

**cURL 测试命令**：
```bash
# 模拟用户 ID 为 9527 的人抢购 1001 号商品
curl -X POST "http://localhost:9000/seckill/do?userId=9527&skuId=1001"
```
**期望返回 JSON (抢到了名额)**：
```json
{
  "status": "QUEUING",
  "message": "秒杀成功，正在创建订单...",
  "requestId": "2262ccbeaa1d4ed9a60e0a30b42f1f41"
}
```
**期望返回 JSON (没抢到或重复抢)**：
```json
{
  "status": "FAIL",
  "message": "商品已售罄", 
  "requestId": null
}
```
*(注：同一 userId 反复请求，会触发幂等，返回“您已参与过该活动”)*

### 3. 前端动作：轮询查询订单是否落库
**场景**：由于请求只放进了 MQ，真正的 PostgreSQL 插入是异步的。前端页面此时应该显示一个“菊花转圈圈”，每隔 1 秒钟拿着上一步返回的 `requestId` 来调用本接口，直到查到最终订单号才跳转到支付界面。

- **URL**: `/seckill/result/{requestId}`
- **Method**: `GET`
- **Path Variable**: `requestId` 就是上一步得到的乱码串。

**cURL 测试命令**：
```bash
curl -X GET "http://localhost:9000/seckill/result/2262ccbeaa1d4ed9a60e0a30b42f1f41"
```
**期望返回 JSON (MQ还在排队中，尚未处理完毕)**：
```json
{
  "status": "PROCESSING",
  "message": "订单处理中...",
  "requestId": null
}
```
**期望返回 JSON (MQ消费者已处理完毕，订单持久化成功！)**：
```json
{
  "status": "SUCCESS",
  "message": "下单成功，订单号：ORDER17197410051019527",
  "requestId": null
}
```

---

## 十、海量并发压测实战 (JMeter)

单纯的单次 `curl` 调用并不能体现这套架构的威力，只有铺天盖地的流量砸过来，才能看到它不动如山的稳定。我们强烈建议您使用 Apache JMeter 进行压测。

### 10.1 JMeter 配置准备
1. 下载并解压 Apache JMeter。
2. 运行 `bin/jmeter.bat` (Windows) 或 `bin/jmeter` (Mac/Linux)。
3. 在左侧 Test Plan 上右键 -> `Add` -> `Threads (Users)` -> `Thread Group`。

### 10.2 配置千万级洪峰线程组
在弹出的 Thread Group 面板中，配置极其极端的参数模拟瞬间秒杀：
- **Number of Threads (users)**: `10000` （让一万个线程整装待发）
- **Ramp-up period (seconds)**: `1` （在 1 秒钟之内，把这 10000 个请求全部砸出去！这就是典型的脉冲流量）
- **Loop Count**: `1`

### 10.3 配置 HTTP 请求
1. 在刚建好的 Thread Group 上右键 -> `Add` -> `Sampler` -> `HTTP Request`。
2. 填写核心压测参数：
   - **Protocol**: `http`
   - **Server Name**: `127.0.0.1`
   - **Port**: `9000` (指向网关)
   - **HTTP Request Method**: `POST`
   - **Path**: `/seckill/do`
3. 配置动态参数（非常关键）：
   如果你固定把 userId 写成 1，因为我们的幂等性控制，除了第一笔成功，剩下的 9999 笔全部会报“已经参与”。这无法测出数据库扣减性能。
   我们利用 JMeter 内置函数动态生成用户ID：
   在 Parameters 下方点击 Add：
   - Name: `userId` , Value: `${__Random(1, 99999999)}` (使用随机数生成器产生大量虚假用户)
   - Name: `skuId` , Value: `1001`

### 10.4 开始一场震撼的压测
1. 添加结果树：右键 Thread Group -> `Add` -> `Listener` -> `View Results Tree` 和 `Summary Report`。
2. 确保在压测前，你已经调用了 `/seckill/warmUp` 接口给 Redis 塞入了 1000 个库存！
3. 点击顶部的绿色大三角形按钮（Start）。
4. **观察震撼的系统表现**：
   - 你会看到 JMeter 疯狂报错（因为网关 Sentinel 限流，直接返回了 HTTP 429 报错，这是符合预期的！这就是大坝起作用了！）
   - 打开 IDEA 的控制台，你会看到 Core 服务毫无波澜，打印出几百几千条“MQ 发送成功”后就安静了。
   - 这时候你去查 PostgreSQL 数据库，不断执行 `SELECT COUNT(*) FROM seckill_order`。
   - 你会发现订单数量正在以一种极其平稳的节奏（比如每秒 100 个），100、200、300 这样均匀地上涨，完全没有卡死。
   - 等待几秒钟，直到数据不再上涨。执行 `SELECT * FROM seckill_stock WHERE sku_id = 1001`，你会震撼地发现，`stock` 的值精确无比地停在了 **`0`**！
   - 执行 `SELECT COUNT(*) FROM seckill_order`，数量精确无比地停在了 **`1000`**！
   - **一万并发，千人秒杀，不宕机，0 超卖，完美收官！**

---

## 十一、常见报错排查与 FAQ

在本地部署和运行过程中，尤其是初学者，难免会遇到环境相关的问题。以下是我们在无数次实战中总结的排错宝典。

### Q1: 启动 Gateway 服务报错：`java.lang.NoClassDefFoundError: jakarta/servlet/Filter`
**原因**：Spring Cloud Gateway 是基于 WebFlux 的响应式非阻塞框架，底层是 Netty，绝不能引入传统的 `spring-boot-starter-web` (内含 Tomcat 和 Servlet)。
**解决**：检查 `seckill-gateway` 的 `pom.xml`，如果误手抖加了 Web 依赖，请立刻删除并重新加载 Maven。本项目提供的原生 POM 中是绝对没有这个依赖的。

### Q2: 请求网关提示 `503 Service Unavailable`
**原因**：网关启动成功，请求也到了，但是网关根据 `lb://seckill-core-service` 去 Nacos 里找名为 `seckill-core-service` 的机器，却没找到！
**解决**：
1. 检查 Core 服务是否真的启动成功且无异常退出了？
2. 登录 Nacos 控制台确认 Core 服务是否在线？
3. 检查 Core 服务 `application.yml` 中的 Nacos 地址是否写错，是否和 Gateway 连的是同一个 Nacos？

### Q3: 消费端无限循环报错，或者报 PostgreSQL 乐观锁错误
**原因**：可能你在压测时，把压测量设得太大，导致 PostgreSQL 承受不住或者主键重复了。或者你忘了初始化库存表导致扣减时抛出 `RuntimeException`。在 `SeckillOrderConsumer` 中，一旦抛异常，Spring 事务会回滚，并且 RocketMQ 会固执地一遍遍重投这条消息（默认重投 16 次），导致控制台疯狂刷屏。
**解决**：
1. 检查你的 `init.sql` 是否执行完整。
2. 去 PostgreSQL 中手动清空 `seckill_order` 表，并将 `seckill_stock` 的 stock 改回 1000。
3. 清除 Redis 中 `seckill:consumed:*` 开头的防重 Key，再试一次。

### Q4: 为什么我的 JMeter 压测发了 1 万请求，最终落库却只有两三百个，连 1000 个都没满？
**原因**：太棒了！你能发现这个问题，说明你真正懂得了网关限流的威力。
我们在 `SentinelGatewayConfig.java` 中设置了单 IP 限流规则 `setCount(100)`。因为你是从本地电脑跑 JMeter，所有的请求对网关来说来源 IP 都是你的局域网 IP (`127.0.0.1` 或 `192.x.x.x`)。网关铁面无私，一秒内同一 IP 超出 100 个请求直接丢掉。一秒钟过去，你的 1 万请求早发完了，所以大部分被当成黄牛刷单拦截了。
**解决**：把代码里防刷的单 IP 限制数值调高（比如改成 10000），或者直接注释掉 `rules.add(ipRule);` 这行代码，再跑压测，你就能看到 PostgreSQL 稳稳生成 1000 笔订单了。

---

## 十二、生产环境部署建议与优化方向

本 Demo 为了能在个人 PC 上顺畅运行，做了相当多的简化和融合。如果您试图将本项目的思想用于真实的千万级企业生产环境，请务必参考以下进阶优化策略：

### 12.1 微服务的深度拆分
真实场景下，决不能把所有业务全揉在 `core-service` 中。
应该严格拆解为：
- **`inventory-service` (库存服务)**：专门负责扣减库存，管理 Redis 与 PostgreSQL 同步。
- **`order-service` (订单服务)**：专门负责监听 MQ 生成复杂订单，对接支付系统。
- **`seckill-service` (秒杀聚合服务)**：仅做校验、鉴权并协调库存。
这三者独立部署成集群，各自扩展（比如秒杀服扩 50 台，库存服扩 10 台）。

### 12.2 前端极致静态化与 CDN
现在的系统 10 万并发打到了网关。真实场景中，我们在前面还会挡一层 CDN (内容分发网络)。
把秒杀活动的 HTML、CSS、JS、图片乃至商品详情 JSON，全部静态化推送到全国各地的 CDN 边缘节点。用户疯狂刷新页面时，根本不会发请求到你的 Java 服务器，全被 CDN 拦截返回了。只有到了 0 点那一下“点击抢购”的动态 AJAX 请求，才会透过 CDN 打到我们的 Spring Cloud Gateway 上。

### 12.3 动态风控与滑块验证码
为了防止机器脚本在零点零毫秒精准发起并发，通常会在页面弹出滑块验证码、选字验证码或答题。
这不是为了为难用户，而是利用“人脑识别图片的耗时不同”，将原本一瞬间 0.001 秒涌入的 10 万请求，人为拉平到 3~5 秒的时间维度上，瞬间把 QPS 压力降低了数十倍。这就叫**请求错峰**。

### 12.4 分库分表与热点数据
如果秒杀不是 1000 件商品，而是 10 万件商品。那一秒钟 10 万次 UPDATE 打向 PostgreSQL 的同一行数据，PostgreSQL 必定行锁严重积压死锁。
此时需要利用 ShardingSphere 等中间件进行**分库分表**，甚至将单行的库存余量拆分成 `stock_1`, `stock_2`, `stock_3` 三行分散记录，扣减时轮询扣减，大幅降低行锁竞争。

---

## 十三、全量核心源码解读附录

为防止学习过程中断，将最关键的灵魂代码做终极盘点汇总。

### [心脏区] - Redis Lua 预扣脚本解读
这是防超卖的真理之门：
```java
private static final String DEDUCT_STOCK_LUA =
        // 从 Redis 的 Hash 表（以 KEYS[1] 为键）中读取 field 为 'stock' 的值，并转为数字存入局部变量 stock
        "local stock = tonumber(redis.call('HGET', KEYS[1], 'stock')) \n" +
        
        // 容错处理：如果压根没查到这个商品，直接返回 -1 通知上游
        "if stock == nil then return -1 end \n" +
        
        // 核心防超卖判断：如果当前库存已经小于等于 0，绝不执行减法，立刻返回 0（售罄）
        "if stock <= 0 then return 0 end \n" +
        
        // 只有上面两关过了，才调用 HINCRBY 把对应的 stock 字段减去 1
        "redis.call('HINCRBY', KEYS[1], 'stock', -1) \n" +
        
        // 顺利完工，返回 1 凯旋
        "return 1";
```
正是这短短 5 行脚本，抵过了数据库成千上万行的锁机制处理代码。在微服务开发中，善用 Redis 的 Lua 脚本化解并发难题，是一项极其高级且迷人的技巧。

---
> 🌟 **致谢**
> 
> 感谢您花时间阅读这份长达千行的全面技术剖析文档。在云原生与大流量并存的今天，掌握秒杀系统的设计不仅是为了应对面试造火箭，更是深刻理解分布式系统架构中关于“可用性”、“一致性”和“容错性”的最佳修炼场。希望这个高压下的艺术品，能为您的技术之旅点亮一盏明灯。

*(End of Documentation)*
