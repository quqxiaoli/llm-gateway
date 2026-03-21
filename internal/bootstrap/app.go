package bootstrap

import (
	"fmt"
	"llm-gateway/internal/config"
	httphandler "llm-gateway/internal/handler/http"
	"llm-gateway/internal/hub"
	"llm-gateway/internal/infra/persistence"
	infraredis "llm-gateway/internal/infra/redis"
	"llm-gateway/internal/middleware"
	"llm-gateway/internal/service"
	"llm-gateway/internal/worker"

	"llm-gateway/internal/domain"
	wshandler "llm-gateway/internal/handler/websocket"

	"github.com/gin-gonic/gin"
	"github.com/hibiken/asynq"
	gorredis "github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type App struct {
	Router          *gin.Engine
	AsynqServer     *asynq.Server
	AsynqClient     *asynq.Client
	AsynqMux        *asynq.ServeMux
	RouterService   *service.RouterService
	Hub             *hub.Hub
	RecoveryService *service.RecoveryService
	MonitorService  *service.MonitorService
}

func New(cfg *config.Config) (*App, error) {
	// 初始化 MySQL
	db, err := gorm.Open(mysql.Open(cfg.MySQL.DSN), &gorm.Config{})
	if err != nil {
		return nil, fmt.Errorf("failed to connect mysql: %w", err)
	}

	// 自动建表
	db.AutoMigrate(&domain.User{})

	// 初始化 Redis
	redisClient, err := infraredis.NewClient(&cfg.Redis)
	if err != nil {
		return nil, fmt.Errorf("failed to connect redis: %w", err)
	}

	// 初始化各层
	stateRepo := infraredis.NewStateRepository(redisClient)
	pubsubRepo := infraredis.NewPubSubRepository(redisClient)
	userRepo := persistence.NewUserRepository(db)

	// 初始化 Service
	authService := service.NewAuthService(userRepo, cfg.JWT.Secret)

	// 初始化 Hub
	h := hub.NewHub(pubsubRepo)

	// 初始化 Asynq Client（用于入队）
	asynqClient := asynq.NewClient(asynq.RedisClientOpt{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})

	inspector := asynq.NewInspector(asynq.RedisClientOpt{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})
	monitorService := service.NewMonitorService(inspector)

	// 初始化节点注册和路由服务
	nodeRegistry := infraredis.NewNodeRegistry(redisClient)
	routerService := service.NewRouterService(nodeRegistry, asynqClient)

	// 初始化 Handler，注入路由服务
	authHandler := httphandler.NewAuthHandler(authService)
	inferenceHandler := httphandler.NewInferenceHandler(asynqClient, stateRepo, routerService, monitorService)
	wsHandler := wshandler.NewHandler(h, stateRepo)

	// 初始化 Worker
	asynqServer := worker.NewServer(cfg)
	inferenceWorker := worker.NewInferenceHandler(
		stateRepo,
		pubsubRepo,
		cfg.LLM.APIKey,
		cfg.LLM.Model,
		cfg.LLM.BaseURL,
		routerService,
	)
	mux := worker.NewMux(inferenceWorker)
	_ = mux

	// 初始化路由
	router := gin.Default()
	setupRoutes(router, authHandler, inferenceHandler, wsHandler, redisClient, cfg)
	recoveryService := service.NewRecoveryService(stateRepo, asynqClient, redisClient)

	return &App{
		Router:          router,
		AsynqServer:     asynqServer,
		AsynqClient:     asynqClient,
		AsynqMux:        mux,
		RouterService:   routerService,
		Hub:             h,
		RecoveryService: recoveryService,
		MonitorService:  monitorService,
	}, nil
}

func setupRoutes(
	r *gin.Engine,
	auth *httphandler.AuthHandler,
	inference *httphandler.InferenceHandler,
	ws *wshandler.Handler,
	redisClient *gorredis.Client,
	cfg *config.Config,
) {
	// 公开路由
	r.POST("/register", auth.Register)
	r.POST("/login", auth.Login)

	// 需要认证的路由
	protected := r.Group("/")
	protected.Use(middleware.Auth(cfg.JWT.Secret))
	protected.Use(middleware.RateLimit(redisClient, 60))
	{
		protected.POST("/inference", inference.Submit)
		protected.GET("/inference/:requestID/status", inference.Status)
		protected.GET("/ws/:requestID", ws.Connect)
	}
}
