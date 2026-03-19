package worker

import (
	"llm-gateway/internal/tasks"

	"github.com/hibiken/asynq"
)

// NewMux 注册任务处理器
// 每种任务类型对应一个 handler，Asynq 根据任务类型自动路由
func NewMux(inferenceHandler *InferenceHandler) *asynq.ServeMux {
	mux := asynq.NewServeMux()
	mux.HandleFunc(tasks.TypeInference, inferenceHandler.Handle)
	return mux
}
