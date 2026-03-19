
```
llm-gateway
├─ cmd
│  └─ server
│     └─ main.go
├─ internal
│  ├─ bootstrap
│  ├─ config
│  ├─ domain
│  ├─ handler
│  │  ├─ http
│  │  └─ websocket
│  ├─ hub
│  ├─ infra
│  │  ├─ persistence
│  │  └─ redis
│  ├─ middleware
│  ├─ service
│  ├─ tasks
│  └─ worker
├─ config.yaml
└─ go.mod
```
```
llm-gateway
├─ cmd
│  └─ server
│     └─ main.go
├─ internal
│  ├─ bootstrap
│  │  └─ app.go
│  ├─ config
│  │  └─ config.go
│  ├─ domain
│  │  ├─ inference.go
│  │  ├─ node.go
│  │  └─ user.go
│  ├─ handler
│  │  ├─ http
│  │  │  ├─ auth.go
│  │  │  └─ inference.go
│  │  └─ websocket
│  │     └─ handler.go
│  ├─ hub
│  │  └─ hub.go
│  ├─ infra
│  │  ├─ persistence
│  │  │  └─ user_repository.go
│  │  └─ redis
│  │     ├─ client.go
│  │     ├─ pubsub.go
│  │     └─ state.go
│  ├─ middleware
│  │  ├─ auth.go
│  │  └─ ratelimit.go
│  ├─ service
│  │  └─ auth.go
│  ├─ tasks
│  │  └─ tasks.go
│  └─ worker
│     ├─ handler.go
│     ├─ inference_handler.go
│     └─ server.go
├─ README.md
├─ config.yaml
├─ go.mod
└─ go.sum
```