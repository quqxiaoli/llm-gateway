package main

import (
	"context"
	"fmt"
	"llm-gateway/internal/bootstrap"
	"llm-gateway/internal/config"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	// 加载配置
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	// 初始化所有依赖
	app, err := bootstrap.New(cfg)
	if err != nil {
		log.Fatalf("failed to bootstrap app: %v", err)
	}
	defer app.AsynqClient.Close()

	// 启动节点心跳，定期向 Redis 上报本节点负载
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app.RouterService.StartHeartbeat(ctx)
	app.Hub.StartGlobalSubscriber(ctx)
	go app.RecoveryService.RecoverStaleRequests(context.Background())
	app.Hub.StartGlobalSubscriber(ctx)
	app.MonitorService.Start(ctx)

	// 启动 Asynq Worker（后台 goroutine）
	go func() {
		if err := app.AsynqServer.Run(app.AsynqMux); err != nil {
			log.Fatalf("asynq server error: %v", err)
		}
	}()

	// 启动 HTTP 服务
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Server.Port),
		Handler: app.Router,
	}

	go func() {
		log.Printf("server running on :%d", cfg.Server.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	// 优雅退出：收到 SIGINT/SIGTERM 信号后等待请求处理完再关闭
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down...")
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	app.AsynqServer.Shutdown()
}
