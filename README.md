# LLM Gateway

一个面向生产环境的 LLM 推理网关，使用 Go 实现。提供统一的 HTTP 入口接收推理请求，通过分布式任务队列调度到多节点 Worker，再以 WebSocket 流式回传 token，并支持断线续传、宕机恢复、负载路由和过载降级。

![architecture](./llm_gateway_architecture.svg)

---

## 核心特性

- **异步任务队列**：基于 [Asynq](https://github.com/hibiken/asynq) + Redis，请求入队后立即返回 `request_id`，Worker 后台消费，避免长连接占用 HTTP 协程。
- **三级优先级队列**：`critical / default / low` 按 6:3:1 权重消费，保证交互式请求的延迟。
- **多节点负载路由**：节点定期向 Redis 上报队列深度，Gateway 把任务入到队列最浅的节点专属队列，类似最少连接算法。
- **WebSocket 流式回传**：Worker 通过 Redis Pub/Sub 把 token 推到任意 Gateway 实例，Hub 全局共享一个 `PSubscribe`，避免每个连接一个订阅造成连接放大。
- **断线续传**：所有 token 同时写入 Redis List 持久化，客户端重连后可按 offset 续读，不丢内容。
- **背压控制**：每个 WebSocket 连接独享一个带缓冲的 send channel，缓冲打满后等待 100ms，仍打满则断开慢消费者，保护 Hub。
- **宕机恢复**：Worker 崩溃时未完成的任务停留在 `dispatched` 状态，Recovery Service 启动时扫描状态索引，从持久化的 payload 重新入队。`SetNX` 锁保证并发恢复时单次重投。
- **过载降级**：Monitor Service 定期采样所有队列的 Pending 数，超过阈值后 `Submit` 接口直接返回 `503`，让上游早失败、不堆积。
- **令牌桶限流**：Redis Lua 脚本实现原子的令牌桶算法，按用户 / 按模型两个维度独立限流，避免单用户或单模型打爆 LLM API。
- **JWT 认证**：bcrypt(cost=12) 存储密码，HS256 JWT 24h 过期，标准 `Authorization: Bearer` 头。

## 架构

```
        Client
          │ HTTP                                WS (stream tokens)
          ▼                                       ▲
 ┌──────────────────┐  enqueue  ┌──────────────────────────┐
 │  Gateway (Gin)   │──────────▶│  Redis (Asynq queues)    │
 │  · Auth (JWT)    │           │  · critical/default/low  │
 │  · RateLimit     │           │  · node:<hostname>       │
 │  · Router        │           └────────────┬─────────────┘
 │  · Monitor       │                        │ dequeue
 │  · Hub (WS)      │                        ▼
 └────────┬─────────┘            ┌──────────────────────────┐
          │                      │  Worker (Asynq)          │
          │  Pub/Sub             │  · Call LLM API (stream) │
          │ ◀────────────────────│  · Publish tokens        │
          │                      └──────────────────────────┘
          ▼
   Redis Pub/Sub  ──▶ Hub  ──▶ WebSocket client
   Redis List (持久化 tokens, 用于断线续传)
   Redis SET (按状态索引 requestID, 用于宕机恢复)
   MySQL (User)
```

### 请求生命周期

1. 客户端 `POST /inference`，Gateway 生成 `request_id`，把状态写成 `pending`，payload 持久化到 Redis，按路由结果入队，立即返回 `request_id`。
2. 客户端用该 `request_id` 建立 `GET /ws/:requestID` 长连接，Hub 注册连接并先把已缓存的 token 补发。
3. Worker 消费任务，调用 LLM API 拿到 SSE 流，每个 token 同时 `RPUSH` 到 Redis List（持久化）和 `PUBLISH` 到 Redis 频道（实时推送）。
4. Hub 通过全局 `PSubscribe` 收到 token，按 `request_id` 路由到对应的 WebSocket，writePump 串行写出保证顺序。
5. 任务完成时 Worker 把状态置为 `completed`，连接断开后 token 仍在 Redis List 里可续读。

## 目录结构

```
llm-gateway
├─ cmd/server/main.go              # 程序入口，启动 HTTP / Worker / 后台 goroutine
├─ internal
│  ├─ bootstrap/app.go             # 依赖注入：所有组件在这里组装
│  ├─ config/                      # Viper 读 YAML
│  ├─ domain/                      # 领域模型：User / InferenceRequest / NodeStatus
│  ├─ handler
│  │  ├─ http/                     # auth, inference 提交 / 状态查询
│  │  └─ websocket/                # WebSocket 升级、心跳、断线续传
│  ├─ hub/                         # WebSocket 连接管理，全局 Pub/Sub 订阅，背压
│  ├─ infra
│  │  ├─ persistence/              # GORM 用户表
│  │  └─ redis/                    # Redis 客户端 / 状态仓库 / Pub/Sub / 节点注册
│  ├─ middleware/                  # JWT 认证、令牌桶限流（Lua 原子操作）
│  ├─ service
│  │  ├─ auth.go                   # 注册 / 登录 / JWT 签发
│  │  ├─ router.go                 # 节点心跳 + 最少队列路由
│  │  ├─ monitor.go                # 队列深度采样 + 过载降级
│  │  └─ recovery.go               # 扫描 dispatched 状态，重投未完成任务
│  ├─ tasks/                       # Asynq 任务定义、队列常量
│  └─ worker/                      # Asynq Worker：调用 LLM API、流式发布 token
├─ config.example.yaml
├─ go.mod
└─ go.sum
```

## 技术栈

| 层 | 技术 |
| --- | --- |
| Web 框架 | Gin |
| 任务队列 | Asynq (Redis-backed) |
| ORM | GORM + MySQL |
| 缓存 / 状态 / Pub/Sub | Redis |
| WebSocket | gorilla/websocket |
| 认证 | golang-jwt + bcrypt |
| 配置 | Viper |

## 快速开始

### 环境准备

- Go 1.25+
- Redis 7+
- MySQL 8+

### 配置

```bash
cp config.example.yaml config.yaml
# 编辑 config.yaml，填入 MySQL DSN、LLM API key、JWT secret
```

`config.yaml` 已在 `.gitignore` 中，不会被提交。

### 启动

```bash
go mod download
go run ./cmd/server
```

服务默认监听 `:8080`。Worker 和 HTTP 服务在同一进程内，可以横向扩多个实例，节点会自动通过 Redis 互相发现。

## API

### 注册 / 登录

```bash
curl -X POST localhost:8080/register \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"secret"}'

curl -X POST localhost:8080/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"secret"}'
# => {"token":"<jwt>"}
```

### 提交推理请求

```bash
curl -X POST localhost:8080/inference \
  -H "Authorization: Bearer <jwt>" \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"hello","priority":1}'
# => {"request_id":"<uuid>","status":"pending","queue":"node:<host>"}
```

### 流式接收 token

```bash
# 用 wscat 或浏览器 WebSocket
wscat -c "ws://localhost:8080/ws/<request_id>"
```

### 查询状态

```bash
curl -H "Authorization: Bearer <jwt>" \
  localhost:8080/inference/<request_id>/status
```

## 设计要点

- **Redis 当多面手**：状态用 `String` + TTL，按状态索引用 `Set`，token 流用 `List`（断线续传）+ `Pub/Sub`（实时推送），节点心跳用 `String` + TTL（30s 超时即下线），任务队列用 Asynq。
- **限流原子化**：令牌桶补充 + 扣减必须原子，否则高并发下双取双扣会破规则。用 Redis Lua 把整个判断和写回放在一条命令里。
- **背压而非丢消息**：慢消费者会拖垮 Hub 的写循环。每个连接独立的 send channel + 写超时 + 主动断开，把问题局限在单连接。
- **避免双订阅放大**：早期版本每个 WebSocket 连接一个 Redis 订阅，连接数 N 等于订阅 N。改成 Hub 全局 `PSubscribe` 一次，再按 `request_id` 路由，订阅数恒为 1。
- **任务幂等 + 恢复锁**：Worker 崩溃后任务可能被重投，Recovery 用 `SetNX` 拿锁保证单次重入队，状态转换基于 Redis 顺序索引避免脏写。

## 后续可以扩展

- Prometheus 指标导出（队列深度、p99 延迟、降级次数）
- 多 LLM provider 抽象 + 故障切换
- 持久化推理结果到数据库供历史检索
- 接入 OpenTelemetry 做全链路追踪
