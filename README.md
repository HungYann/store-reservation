# 线下门店限量商品预约系统设计

> 目标：多端用户可在线预约门店限量商品，2 小时内到店核销；任何情况下不超卖，同时避免未到店用户长期占用库存。系统采用微服务架构，核心链路用 gRPC，同步库存判断，异步释放与补偿。

## 目录

1. [关键假设](#1-关键假设)
2. [架构与服务划分](#2-架构与服务划分)
3. [图示设计](#3-图示设计)
4. [数据模型](#4-数据模型)
5. [核心接口（REST 对外，gRPC 对内）](#5-核心接口rest-对外grpc-对内)
6. [生命周期与状态机](#6-生命周期与状态机)
7. [并发与 Saga 一致性设计](#7-并发与-saga-一致性设计)
8. [关键流程](#8-关键流程)
9. [失败处理与资产保护](#9-失败处理与资产保护)
10. [扩容设计](#10-扩容设计)
11. [考虑过但放弃的方案](#11-考虑过但放弃的方案)
12. [已知风险 / 未解决问题](#12-已知风险--未解决问题)

## 1. 关键假设

1. 库存维度是 `store_id + sku_id`，每个门店维护自己的物理库存，不存在全局库存池。
2. 一次预约默认锁定 1 件商品；如需多件预约，可把 `quantity` 加入接口和库存扣减条件。
3. 支持多端入口：App / H5 / 小程序 / 门店 POS，但所有写操作统一经过 API Gateway，避免绕过库存服务。
4. 预约成功后生成不可转让的 `reservation_code`，绑定 `user_id + store_id + sku_id`；核销码 2 小时后过期。
5. 同一用户对同一门店同一 SKU 同时只能有一个未核销预约，避免恶意占坑。
6. 优先级：`不超卖 > 生命周期自动释放 > 高并发体验`。允许用户看到有货但提交时抢不到。
7. 时间统一用服务端 `timestamp` 存储和判断，展示层再做时区转换，避免客户端时间和时区影响。

## 2. 架构与服务划分

| 服务 | 职责 | 说明 |
|---|---|---|
| API Gateway | 鉴权、限流、Request-ID、路由 | 接入 App/H5/小程序/POS |
| Reservation Service | 预约单状态机、幂等、核销码生命周期 | 本题核心服务 |
| Inventory Service | 门店 SKU 库存查询、预占、释放、核销扣减 | 强一致边界 |
| Store Service | 门店信息、营业状态、核销终端管理 | 校验门店是否可预约 |
| Notification Service | 预约成功/快过期/释放通知 | 异步消息 |
| Scheduler/Workflow | Saga 编排、2 小时超时释放、失败重试、补偿扫描 | 可用 Temporal / 延迟队列实现 |

核心判断：预约不是直接消费库存，而是一次有 TTL 的库存预占。核销后才把预占库存转为已售；超时未核销则释放预占库存。

## 3. 图示设计

### 3.1 目录式整体架构图

```mermaid
flowchart TD
    Overview["1. 系统概述<br/>线下门店限量商品预约<br/>2 小时核销 / 不超卖 / 自动释放"]
    Scope["2. 本期范围边界<br/>预约 / 核销 / 超时释放 / 对账<br/>不含复杂营销和跨店调拨"]

    subgraph Arch["3. 系统架构设计"]
        Services["3.1 微服务划分<br/>Gateway / Reservation / Inventory / Store / Product / Workflow / Notify"]
        Comm["3.2 服务间通信与 Request-ID<br/>REST 对外 / gRPC 对内 / MQ 异步 / 全链路 request_id"]
        API["3.3 API 接口设计规范<br/>预约接口 / 核销接口 / 查询接口"]
        Diagram["3.4 整体架构图<br/>多端入口 -> 微服务 -> 数据层 -> 补偿对账"]
    end

    subgraph Consistency["4. 分布式事务与一致性"]
        Choice["4.1 方案选型<br/>不用 2PC<br/>Temporal 编排式 Saga + 本地事务 + Outbox/补偿"]
        Oversell["4.2 库存超卖防护<br/>store_id + sku_id 条件更新<br/>available > 0"]
        Idem["4.3 幂等与补偿<br/>request_id / verify_request_id / timer retry / reconcile"]
    end

    subgraph DataPerf["5. 数据与性能优化"]
        Storage["5.1 存储选型<br/>MySQL 强一致 / Redis 展示缓存 / MQ 事件"]
        Tables["5.2 核心表结构<br/>store_stock / reservation_order / stock_txn_log"]
        DataFlow["5.3 数据流设计<br/>预占 -> 核销 -> 释放 -> 对账"]
        Hotspot["5.4 高并发优化<br/>热点限流 / 队列 / 分片 / Worker 扩容"]
    end

    Obs["6. 可观测性<br/>Request-ID / Trace / 库存流水 / 对账告警"]
    Tech["7. 技术选型总览<br/>Go + gRPC / MySQL / Redis / Temporal / MQ"]
    ADR["8. ADR<br/>为什么选择 TTL 预占式库存<br/>为什么不用 2PC"]

    Overview --> Scope --> Arch
    Services --> Comm --> API --> Diagram
    Arch --> Consistency
    Choice --> Oversell --> Idem
    Consistency --> DataPerf
    Storage --> Tables --> DataFlow --> Hotspot
    DataPerf --> Obs --> Tech --> ADR
```

### 3.2 整体微服务架构图

```mermaid
flowchart TD
    subgraph Client["多端入口"]
        App["App"]
        H5["H5 / 小程序"]
        POS["门店 POS / 店员核销端"]
    end

    Gateway["API Gateway<br/>鉴权 / 限流 / Request-ID / 路由"]
    Reservation["Reservation Service<br/>预约单状态机 / 幂等 / 核销码生命周期"]
    Inventory["Inventory Service<br/>门店库存预占 / 核销 / 释放"]
    Store["Store Service<br/>门店状态 / 营业时间 / 核销终端"]
    Product["Product Service<br/>商品 / SKU / 上下架"]
    Workflow["Workflow / Scheduler<br/>Temporal Saga Manager / Timer / 补偿扫描"]
    Notify["Notification Service<br/>预约成功 / 快过期 / 释放通知"]
    MQ["MQ / Outbox<br/>可靠事件投递"]
    Reconcile["Reconcile Job<br/>库存对账 / 异常修复"]

    StockDB[("MySQL: store_stock<br/>库存强一致")]
    OrderDB[("MySQL: reservation_order<br/>预约单状态")]
    LogDB[("MySQL: stock_txn_log<br/>库存流水审计")]
    Redis[("Redis<br/>库存展示缓存 / 限流计数")]

    Client --> Gateway
    Gateway --> Reservation
    Gateway --> Store
    Gateway --> Product
    Gateway --> Redis

    Reservation --> Inventory
    Reservation --> Workflow
    Reservation --> Notify
    Reservation --> OrderDB
    Reservation --> MQ

    Inventory --> StockDB
    Inventory --> LogDB

    Workflow --> Reservation
    Workflow --> Inventory
    MQ --> Notify
    MQ --> Reconcile

    Reconcile --> StockDB
    Reconcile --> OrderDB
    Reconcile --> LogDB
```

### 3.3 服务调用边界图

```mermaid
flowchart LR
    User["用户端预约"] --> Gateway["API Gateway"]
    Clerk["店员 POS 核销"] --> Gateway
    Gateway --> RS["Reservation Service<br/>订单状态 owner"]
    RS --> IS["Inventory Service<br/>库存 owner"]
    RS --> WF["Workflow/Scheduler<br/>生命周期 owner"]
    IS --> DB1[("store_stock")]
    RS --> DB2[("reservation_order")]
    IS --> DB3[("stock_txn_log")]

    Cache[("Redis 展示缓存")] -. "只读展示 / 限流" .-> Gateway
    Cache -. "不参与最终扣减" .-> IS
```

### 3.4 库存维度图

```mermaid
flowchart TD
    SKU["SKU-90021"] --> StoreA["门店 A 库存<br/>store_id=3101"]
    SKU --> StoreB["门店 B 库存<br/>store_id=3102"]
    SKU --> StoreC["门店 C 库存<br/>store_id=3103"]

    StoreA --> AStock["total=10<br/>locked=2<br/>sold=3<br/>available=5"]
    StoreB --> BStock["total=5<br/>locked=0<br/>sold=1<br/>available=4"]
    StoreC --> CStock["total=0<br/>locked=0<br/>sold=0<br/>available=0"]
```

## 4. 数据模型

### 4.1 `store_stock` 门店库存表

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | bigint PK | 主键 |
| `store_id` | bigint | 门店 ID |
| `sku_id` | bigint | SKU ID |
| `total_stock` | int | 门店物理总库存 |
| `locked_stock` | int | 已预约未核销库存 |
| `sold_stock` | int | 已核销库存 |
| `version` | int | 乐观锁版本 |
| `updated_at` | timestamp | 更新时间 |

关键索引：`uk_store_sku(store_id, sku_id)`，`idx_sku(sku_id)`。

### 4.2 `reservation_order` 预约单表

| 字段 | 类型 | 说明 |
|---|---|---|
| `reservation_id` | bigint PK | 预约单号 |
| `request_id` | varchar(64) | 幂等键 |
| `reservation_code` | varchar(64) | 核销码，不可转让 |
| `verify_request_id` | varchar(64) null | 核销幂等键 |
| `user_id` | bigint | 用户 ID |
| `store_id` | bigint | 门店 ID |
| `sku_id` | bigint | SKU ID |
| `status` | varchar(16) | `PENDING/RESERVED/VERIFYING/EXPIRING/VERIFIED/EXPIRED/CANCELED/FAILED` |
| `expire_at` | timestamp | 预约过期时间 |
| `verified_at` | timestamp null | 核销时间 |
| `created_at` | timestamp | 创建时间 |
| `updated_at` | timestamp | 更新时间 |

关键索引：`uk_request_id(request_id)`，`uk_code(reservation_code)`，`uk_verify_request_id(verify_request_id)`，`idx_expire(status, expire_at)`，`idx_user_sku_status(user_id, store_id, sku_id, status)`。

### 4.3 `stock_txn_log` 库存流水表

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | bigint PK | 主键 |
| `reservation_id` | bigint | 预约单 |
| `store_id` | bigint | 门店 ID |
| `sku_id` | bigint | SKU ID |
| `action` | varchar(32) | `RESERVE/VERIFY/EXPIRE_RELEASE/CANCEL_RELEASE` |
| `delta_locked` | int | 锁定库存变化 |
| `delta_sold` | int | 已售库存变化 |
| `created_at` | timestamp | 创建时间 |

关键索引：`idx_reservation(reservation_id)`，`idx_store_sku_time(store_id, sku_id, created_at)`。

## 5. 核心接口（REST 对外，gRPC 对内）

### 5.1 预约接口

`POST /api/v1/reservations`

```json
{
  "request_id": "req-20260706-001",
  "user_id": 10001,
  "store_id": 3101,
  "sku_id": 90021
}
```

```json
{
  "reservation_id": 20260706000123,
  "reservation_code": "RC-7K92XQ",
  "status": "RESERVED",
  "expire_at": 1783324200
}
```

失败：`OUT_OF_STOCK`、`DUPLICATE_ACTIVE_RESERVATION`、`STORE_NOT_AVAILABLE`。

### 5.2 核销接口

`POST /api/v1/reservations/verify`

```json
{
  "verify_request_id": "verify-20260706-001",
  "reservation_code": "RC-7K92XQ",
  "store_id": 3101,
  "operator_id": "clerk_223"
}
```

```json
{
  "reservation_id": 20260706000123,
  "status": "VERIFIED",
  "verified_at": 1783320100
}
```

失败：`RESERVATION_EXPIRED`、`ALREADY_VERIFIED`、`STORE_MISMATCH`。

内部 gRPC 示例：

```proto
service InventoryService {
  rpc ReserveStock(ReserveStockRequest) returns (ReserveStockReply);
  rpc ConfirmStock(ConfirmStockRequest) returns (ConfirmStockReply);
  rpc ReleaseStock(ReleaseStockRequest) returns (ReleaseStockReply);
}
```

## 6. 生命周期与状态机

库存口径：

```text
available_stock = total_stock - locked_stock - sold_stock
```

状态机不仅描述预约单状态，也约束库存如何变化。关键点是：预约成功先进入 `locked_stock`，核销成功后从 `locked_stock` 转入 `sold_stock`，超时或取消则从 `locked_stock` 释放回可用库存。

### 6.1 预约单状态机

```mermaid
stateDiagram-v2
    [*] --> PENDING: create request / stock unchanged
    PENDING --> RESERVED: reserve success / locked+1
    PENDING --> FAILED: reserve failed / stock unchanged
    RESERVED --> VERIFYING: verify accepted / stock unchanged
    VERIFYING --> VERIFIED: confirm success / locked-1, sold+1
    VERIFYING --> RESERVED: retryable failure / stock unchanged
    VERIFYING --> FAILED: unknown result / stock frozen for audit
    RESERVED --> EXPIRING: 2h timeout accepted / stock unchanged
    EXPIRING --> EXPIRED: release success / locked-1
    EXPIRING --> FAILED: release unknown / stock frozen for audit
    RESERVED --> CANCELED: cancel / locked-1
    VERIFIED --> [*]
    EXPIRED --> [*]
    CANCELED --> [*]
    FAILED --> [*]
```

### 6.2 库存变化状态图

```mermaid
flowchart LR
    Available["可用库存<br/>available"] -->|"预约成功<br/>locked+1"| Locked["锁定库存<br/>locked"]
    Locked -->|"核销成功<br/>locked-1, sold+1"| Sold["已售库存<br/>sold"]
    Locked -->|"超时 / 取消<br/>locked-1"| Available
    Locked -->|"未知失败<br/>冻结对账"| Frozen["冻结态<br/>人工审计"]
    Frozen -->|"确认未售出"| Available
    Frozen -->|"确认已核销"| Sold
```

生命周期规则：

1. `PENDING`：预约请求已受理，但库存尚未锁定，不对用户承诺成功。
2. `RESERVED`：预约成功，`locked_stock + 1`，用户暂时占住门店库存。
3. `VERIFYING`：正在核销，库存不变化，只是抢占这张预约单的处理权，防止 POS 重复点击造成重复扣减。
4. `EXPIRING`：正在执行超时释放，库存暂不变化，防止释放任务重复执行。
5. `VERIFIED`：核销成功，`locked_stock - 1`，`sold_stock + 1`，库存最终消费，终态。
6. `EXPIRED`：超过 2 小时未核销且释放成功，`locked_stock - 1`，可用库存自然增加，终态。
7. `CANCELED`：用户/系统取消，`locked_stock - 1`，可用库存自然增加，终态。
8. `FAILED`：核销或释放结果未知，库存先冻结不自动释放，进入人工对账，避免资产损失。

状态与库存变化表：

| 状态转移 | 触发 | 订单状态变化 | 库存变化 | 目的 |
|---|---|---|---|---|
| 创建请求 | 用户提交预约 | `INIT -> PENDING` | 不变 | 记录幂等请求，暂不承诺库存 |
| 创建预约 | 库存预占成功 | `PENDING -> RESERVED` | `locked_stock + 1` | 先占住物理库存，防止超卖 |
| 发起核销 | 门店 POS 扫码 | `RESERVED -> VERIFYING` | 不变 | 抢处理权，防重复核销 |
| 核销成功 | 库存确认成功 | `VERIFYING -> VERIFIED` | `locked_stock - 1, sold_stock + 1` | 把预占库存转为已售 |
| 核销可重试失败 | DB/下游临时错误 | `VERIFYING -> RESERVED` | 不变 | 允许重新核销，不释放库存 |
| 核销未知失败 | 结果不确定 | `VERIFYING -> FAILED` | 不变，冻结 | 防止重复扣减或错误释放 |
| 发起释放 | 2 小时 Timer | `RESERVED -> EXPIRING` | 不变 | 抢释放处理权，防重复释放 |
| 释放成功 | Inventory 释放成功 | `EXPIRING -> EXPIRED` | `locked_stock - 1` | 释放约了不来的库存 |
| 主动取消 | 用户/风控取消 | `RESERVED -> CANCELED` | `locked_stock - 1` | 释放无效预约占用 |

状态流转原则：

1. 只有 `PENDING` 可以进入 `RESERVED/FAILED`；只有 `RESERVED` 可以进入 `VERIFYING/EXPIRING/CANCELED`。
2. `VERIFIED/EXPIRED/CANCELED/FAILED` 都是终态，终态不能再改库存。
3. 所有状态更新都带条件：`WHERE reservation_id=? AND status=?`。谁先更新成功，谁获得处理权。
4. 核销和超时释放可能同时发生，依赖状态 CAS 竞争；核销先成功则不释放，释放先成功则核销失败。
5. 单服务内的状态变化、库存变化和流水必须各自通过本地事务提交；跨 Reservation 和 Inventory 的状态一致性由 Saga 编排、补偿和对账保证。

## 7. 并发与 Saga 一致性设计

### 7.1 Saga 模式适用性

如果 Reservation Service 和 Inventory Service 各自拥有数据库，本系统不能把“预约单状态 + 库存扣减”写成一个跨服务本地事务。更合理的做法是：每个服务只提交自己的本地事务，跨服务流程由 Temporal 做编排式 Saga。

本题的底线是“不超卖”，所以 Saga 不是用来弱化库存一致性。库存扣减本身仍然必须在 Inventory Service 内通过单条条件更新强一致完成；Saga 负责跨服务流程失败后的补偿、重试和最终一致。

```mermaid
flowchart TD
    Start["StartReservationSaga"] --> T1["T1: Reservation<br/>创建 PENDING 预约单"]
    T1 --> T2["T2: Inventory<br/>ReserveStock<br/>locked_stock + 1"]
    T2 --> T3["T3: Reservation<br/>确认 RESERVED<br/>生成 reservation_code / expire_at"]
    T3 --> T4["T4: Workflow<br/>启动 2h Timer / 写 Outbox"]
    T4 --> Success["Saga Success"]

    T2 -->|无库存| C1["C1: Reservation<br/>标记 FAILED / OUT_OF_STOCK"]
    T3 -->|失败| C2["C2: Inventory<br/>ReleaseStock<br/>locked_stock - 1"]
    C2 --> C3["C3: Reservation<br/>标记 CANCELED / FAILED"]
    T4 -->|失败| Retry["Outbox / Scanner<br/>重试启动 Timer<br/>不立即释放库存"]
```

预约 Saga 映射：

| 步骤 | 本地事务 | 成功结果 | 失败补偿 |
|---|---|---|---|
| `T1` | Reservation 创建 `PENDING` 预约单 | 获得 `reservation_id` | 标记 `FAILED` |
| `T2` | Inventory 条件更新库存 | `locked_stock + 1` | 如果后续失败，执行 `ReleaseStock` |
| `T3` | Reservation 更新为 `RESERVED` | 生成核销码和过期时间 | 执行 `C2 -> C3` |
| `T4` | Workflow/Outbox 启动 2 小时释放任务 | 生命周期开始 | Outbox 重试，定时扫描兜底 |

核销 Saga 映射：

| 步骤 | 本地事务 | 成功结果 | 失败补偿 |
|---|---|---|---|
| `T1` | Reservation `RESERVED -> VERIFYING` | 抢到核销处理权 | 抢不到则返回当前终态 |
| `T2` | Inventory `locked_stock - 1, sold_stock + 1` | 库存转已售 | 可确定失败则回到 `RESERVED` |
| `T3` | Reservation `VERIFYING -> VERIFIED` | 核销终态 | 结果未知则 `FAILED` 冻结并对账 |

超时释放 Saga 映射：

| 步骤 | 本地事务 | 成功结果 | 失败补偿 |
|---|---|---|---|
| `T1` | Reservation `RESERVED -> EXPIRING` | 抢到释放处理权 | 抢不到说明已核销/取消 |
| `T2` | Inventory `locked_stock - 1` | 库存释放 | 可重试失败则继续重试 |
| `T3` | Reservation `EXPIRING -> EXPIRED` | 释放终态 | 结果未知则 `FAILED` 冻结并对账 |

结论：本系统符合“编排式 Saga”的思路，但需要明确库存服务内部仍是强一致本地事务；Saga 解决的是跨服务长流程的最终一致和补偿，不负责用最终一致去防超卖。

### 7.2 为什么不采用 2PC

2PC 可以提供更强的跨服务原子提交语义，但不适合这个预约系统。

| 方案 | 特点 | 本系统的问题 |
|---|---|---|
| 2PC | 协调者要求 Reservation、Inventory 等参与者一起 prepare/commit | 参与者需要长时间持有资源，协调者故障时可能阻塞 |
| Saga | 每个服务提交自己的本地事务，失败后执行补偿 | 接受短暂中间态，但可通过状态机、幂等、对账保证最终一致 |

不用 2PC 的原因：

1. 预约生命周期长。用户有 2 小时核销窗口，如果用 2PC 思路把资源锁到最终核销，库存行和事务资源会被长时间占用，系统吞吐会很差。
2. 微服务可用性会下降。2PC 的协调者或参与者异常时，事务可能进入阻塞状态；门店预约高峰期更需要服务降级和补偿，而不是全链路等待。
3. 参与者未来会变多。后续如果接入支付、优惠券、通知、风控、积分等服务，2PC 会让所有服务耦合在同一提交协议中，扩展成本高。
4. 业务允许补偿。预约本质是“有期限的库存预占”，不是银行转账类必须瞬时强一致的场景；超时释放、取消、退款都能建模成补偿事务。
5. 防超卖不依赖 2PC。真正防超卖的关键在 Inventory Service 内部对 `store_id + sku_id` 的条件更新：`available_stock > 0`。跨服务使用 Saga 不会降低库存扣减这一点的强一致性。

因此本方案选择：库存服务内部强一致，本地事务保证单库正确；跨服务流程使用 Temporal 编排式 Saga，配合 Outbox、幂等键和对账任务保证最终一致。

### 7.3 并发设计

这里不是把所有步骤串行化，而是区分“可并发”和“必须串行”的边界。

可并发的步骤：

1. 多端库存展示、门店状态查询、用户资格校验可以并发执行。
2. 预约成功后的通知、埋点、日志、过期提醒可以异步并发。
3. 不同 `store_id + sku_id` 的库存扣减可以天然并发，因为落到不同库存行。
4. 不同用户、不同门店、不同 SKU 的预约单生命周期可以由多个 Workflow Worker 并发处理。

必须串行或互斥的步骤：

1. 同一个 `store_id + sku_id` 的库存扣减必须通过一条条件更新保护，不能先查库存再扣库存。
2. 同一张预约单的核销、取消、过期释放必须通过状态机 CAS 互斥。
3. 同一用户同门店同 SKU 的有效预约要用唯一约束或条件查询保护，避免重复占坑。

并发控制手段：

1. 数据库条件更新：`available > 0` 是防超卖的最后防线。
2. 乐观锁 `version`：热点冲突时失败重试或直接返回无库存。
3. 幂等键：预约用 `request_id`，核销用 `verify_request_id`，释放用 `reservation_id + action`。
4. 分布式任务编排：Temporal/延迟队列负责 2 小时生命周期，Worker 可水平扩容。
5. 热点限流：按 `store_id + sku_id` 做令牌桶或队列，保护数据库库存行。

## 8. 关键流程

### 8.1 预约路径

```mermaid
sequenceDiagram
    participant C as Client
    participant G as API Gateway
    participant R as Reservation Service
    participant I as Inventory Service
    participant DB as MySQL
    participant W as Workflow/Scheduler
    participant N as Notification

    C->>G: POST /reservations
    G->>R: CreateReservation(request_id)
    par 并发校验
        R->>R: check duplicate active reservation
        R->>R: check user eligibility
        R->>R: check sku/store status
    end
    R->>DB: T1 INSERT reservation_order(PENDING)
    R->>I: ReserveStock(store_id, sku_id)
    I->>DB: UPDATE store_stock WHERE available > 0
    DB-->>I: affected rows = 1
    I-->>R: reserved
    R->>DB: T3 UPDATE reservation_order(RESERVED) + code + expire_at
    R->>W: start 2h timer
    R-->>G: RESERVED + reservation_code
    G-->>C: success
    R-->>N: async notify
```

1. Gateway 鉴权、限流，生成 `request_id` 并传入 Reservation Service。
2. 并发执行门店状态、商品状态、用户资格校验。
3. 检查用户是否已有同门店同 SKU 的有效预约。
4. Reservation Service 先创建 `PENDING` 预约单，记录 `request_id`，保证客户端重试幂等。
5. Reservation Service 调 Inventory Service 预占库存。
6. Inventory Service 在自己的本地事务中执行条件扣减：

```sql
UPDATE store_stock
SET locked_stock = locked_stock + 1,
    version = version + 1
WHERE store_id = ?
  AND sku_id = ?
  AND (total_stock - locked_stock - sold_stock) > 0
  AND version = ?;
```

7. 扣减成功后，Reservation Service 将预约单从 `PENDING` 更新为 `RESERVED`，设置 `expire_at = now + 2h`。
8. 如果第 7 步失败，Saga 执行补偿：调用 Inventory Service `ReleaseStock`，并把预约单标记为 `FAILED/CANCELED`。
9. 确认 `RESERVED` 后启动生命周期任务：Temporal Timer / 延迟消息，2 小时后尝试释放。
10. 通知、埋点、短信提醒异步执行，不阻塞预约结果。

### 8.2 核销路径

```mermaid
sequenceDiagram
    participant P as POS
    participant G as API Gateway
    participant R as Reservation Service
    participant I as Inventory Service
    participant DB as MySQL

    P->>G: POST /reservations/verify
    G->>R: Verify(verify_request_id, code)
    R->>DB: UPDATE order SET status=VERIFYING WHERE status=RESERVED AND expire_at>now
    alt 抢到处理权
        R->>I: ConfirmStock(reservation_id)
        I->>DB: locked_stock-1, sold_stock+1
        R->>DB: status=VERIFIED, write VERIFY log
        R-->>G: VERIFIED
    else 已被处理
        R->>DB: query current status
        R-->>G: idempotent result or expired
    end
    G-->>P: result
```

1. 门店 POS 扫描 `reservation_code`，请求核销。
2. 先按 `verify_request_id` 查幂等记录；如果已经成功，直接返回上次结果。
3. 校验门店一致、用户/核销码有效、状态为 `RESERVED`、未超过 `expire_at`。
4. 条件更新预约单：`RESERVED -> VERIFYING`，抢到核销处理权。
5. 同事务更新库存：`locked_stock - 1`，`sold_stock + 1`。
6. 写 `VERIFY` 流水，把预约单更新为 `VERIFIED`。
7. 重复核销、POS 重试、用户重复扫码都只返回幂等结果，不重复扣库存。

核销防重复 SQL 示例：

```sql
UPDATE reservation_order
SET status = 'VERIFYING',
    verify_request_id = ?
WHERE reservation_code = ?
  AND store_id = ?
  AND status = 'RESERVED'
  AND expire_at > ?;
```

### 8.3 超时释放路径

```mermaid
sequenceDiagram
    participant W as Workflow/Scheduler
    participant R as Reservation Service
    participant I as Inventory Service
    participant DB as MySQL

    W->>R: timer fired after 2h
    R->>DB: UPDATE order SET status=EXPIRING WHERE status=RESERVED
    alt 状态更新成功
        R->>I: ReleaseStock(reservation_id)
        I->>DB: locked_stock-1
        R->>DB: status=EXPIRED, write EXPIRE_RELEASE log
    else 已核销或已取消
        R->>DB: query terminal status
    end
```

### 8.4 核销与超时释放竞争图

```mermaid
flowchart TD
    Start["预约单 status=RESERVED"] --> Race{"核销请求和2小时Timer同时到达"}
    Race --> VerifyCAS["核销尝试 CAS<br/>RESERVED -> VERIFYING"]
    Race --> ExpireCAS["释放尝试 CAS<br/>RESERVED -> EXPIRING"]

    VerifyCAS -->|成功| Verified["执行核销<br/>locked-1, sold+1<br/>终态 VERIFIED"]
    VerifyCAS -->|失败| Read1["读取终态<br/>返回已过期/已核销"]

    ExpireCAS -->|成功| Expired["执行释放<br/>locked-1<br/>再进入终态 EXPIRED"]
    ExpireCAS -->|失败| Read2["读取终态<br/>不再释放"]
```

1. Workflow/延迟消息到期后读取预约单。
2. 仅当状态仍为 `RESERVED` 时，先执行 `RESERVED -> EXPIRING`，抢到释放处理权。
3. 调用 Inventory Service 释放库存：`locked_stock - 1`，成功后再把预约单改为 `EXPIRED`。
4. 定时补偿任务每分钟扫描 `status='RESERVED' AND expire_at < now()`，处理漏释放。
5. 状态流转用 CAS 条件更新，保证延迟任务和补偿任务重复执行也不会重复释放；如果释放结果未知，进入 `FAILED` 冻结对账。

Temporal 伪代码：

```go
state := "RESERVED"
timer := workflow.NewTimer(ctx, 2*time.Hour)
verifyCh := workflow.GetSignalChannel(ctx, "verify")

selector.AddFuture(timer, func(workflow.Future) {
    if state == "RESERVED" {
        state = "EXPIRING"
        workflow.ExecuteActivity(ctx, ReleaseStock, reservationID)
        state = "EXPIRED"
    }
})

selector.AddReceive(verifyCh, func(c workflow.ReceiveChannel, _ bool) {
    if state == "RESERVED" {
        state = "VERIFYING"
        workflow.ExecuteActivity(ctx, ConfirmStock, reservationID)
        state = "VERIFIED"
    }
})
```

## 9. 失败处理与资产保护

```mermaid
flowchart TD
    Failure["失败或未知结果"] --> Idempotent["先查幂等键<br/>request_id / verify_request_id"]
    Idempotent -->|已处理| ReturnOld["返回历史结果"]
    Idempotent -->|未处理| StateCAS["状态 CAS 抢处理权"]
    StateCAS -->|成功| LocalTxn["本地事务<br/>状态 + 库存 + 流水"]
    StateCAS -->|失败| ReadStatus["读取当前状态"]
    LocalTxn -->|成功| Done["返回成功"]
    LocalTxn -->|失败但可确定回滚| Retry["重试 / 回到 RESERVED"]
    LocalTxn -->|结果未知| Failed["标记 FAILED<br/>冻结库存"]
    Failed --> Reconcile["库存对账<br/>人工审计"]
```

资产损失主要来自三类问题：重复扣减、该释放没释放、未知结果被再次处理。因此所有写操作都要可幂等、可重试、可对账。

| 场景 | 风险 | 处理 |
|---|---|---|
| 预约请求超时，客户端重试 | 重复占库存 | `request_id` 唯一索引，重复请求返回同一预约单 |
| 库存锁定成功，确认预约单失败 | 库存被凭空占用 | Saga 执行 `ReleaseStock`，预约单从 `PENDING` 标记为 `FAILED/CANCELED` |
| 预约单成功，启动延迟任务失败 | 2 小时后不释放 | Outbox 记录待启动任务，后台补偿；另有定时扫描兜底 |
| 核销请求重复提交 | 重复把库存转为已售 | `verify_request_id` 幂等 + `RESERVED -> VERIFYING` 条件更新 |
| 核销和过期释放同时发生 | 一边卖出一边释放 | 状态 CAS 互斥，只有一个状态更新成功 |
| 核销时库存更新成功但响应失败 | POS 误以为失败后重试 | 再次查询预约单为 `VERIFIED`，返回成功结果 |
| 释放任务重复执行 | 库存多释放 | `RESERVED -> EXPIRING -> EXPIRED` 条件更新，终态不再释放 |
| 数据出现不一致 | 资产损失或库存不平 | `stock_txn_log` 对账：`total_stock = available + locked + sold` |

未知结果处理：

1. 如果外部调用超时但数据库状态已变更，以数据库状态为准。
2. 如果进入 `VERIFYING` 后库存更新多次失败，不继续自动释放，标记 `FAILED` 并进入人工对账。
3. 每日或每小时跑库存对账任务，按库存表、预约单、流水表三方核对。
4. 涉及付款时，退款作为新的 Saga 参与者处理：正向事务是付款确认，补偿事务是退款，事件通过 Outbox 可靠投递，失败可重试。

## 10. 扩容设计

```mermaid
flowchart LR
    Gateway["API Gateway 集群"] --> RS1["Reservation Service x N"]
    Gateway --> RS2["Reservation Service x N"]
    RS1 --> IS["Inventory Service x N"]
    RS2 --> IS

    IS --> ShardA["库存分片/热点队列<br/>store_id+sku_id hash A"]
    IS --> ShardB["库存分片/热点队列<br/>store_id+sku_id hash B"]
    IS --> ShardC["库存分片/热点队列<br/>store_id+sku_id hash C"]

    ShardA --> DB1[("DB shard / table A")]
    ShardB --> DB2[("DB shard / table B")]
    ShardC --> DB3[("DB shard / table C")]

    WF["Workflow Worker x N"] --> RS1
    WF --> RS2
```

1. 多端扩容：所有端走 Gateway，按 `user_id / store_id / sku_id` 做限流，门店 POS 独立鉴权。
2. 服务扩容：Reservation Service 和 Inventory Service 无状态部署，可水平扩容；状态在数据库、Redis、Workflow History 中。
3. 热点商品扩容：按 `store_id + sku_id` 做请求排队或分片限流，避免同一库存行被无限并发击穿。
4. 商品数量快速增加：商品与库存解耦，新增 SKU 时批量写入各门店 `store_stock`，预约链路不依赖商品详情同步完成。
5. 读多写少优化：库存展示可读 Redis 缓存，但预约扣减必须走 Inventory Service 的强一致写路径。

## 11. 考虑过但放弃的方案

| 方案 | 优点 | 放弃原因 |
|---|---|---|
| 抢占式且不过期 | 永远不超卖，实现简单 | 约了不来会长期占库存，热销商品浪费严重 |
| 实际消费时才扣库存 | 预约门槛低，用户体验好 | 多人同时到店会超卖，不满足题目核心要求 |
| 纯 Redis 扣库存后异步落库 | 性能高，适合秒杀 | 线下核销需要可追溯和强一致，故障恢复和对账复杂 |
| DB 悲观锁 `select for update` | 逻辑直观 | 热点 SKU 下锁等待严重，吞吐不稳定 |

本方案选择“有 TTL 的预占式库存”：预约时先占库存，核销或超时后让库存进入明确终态。

## 12. 已知风险 / 未解决问题

1. 热点门店热点 SKU 会造成单行写冲突，需要限流、排队、分片或活动库存单独建模。
2. 延迟消息或 Temporal Worker 故障会造成释放变慢，因此必须有定时扫描补偿。
3. 门店网络异常会影响核销，需要 POS 离线预案和人工补录审计。
4. 黄牛用多账号占坑无法只靠库存系统解决，需要风控、频控和黑名单。
5. 如果预约需要先付款，超时释放时还要接入退款流程，并用 Saga / Outbox 保证退款与库存释放最终一致。
