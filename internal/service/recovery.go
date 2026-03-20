package service

import (
	"context"
	"llm-gateway/internal/domain"
	"llm-gateway/internal/infra/redis"
	"llm-gateway/internal/tasks"
	"log"

	"github.com/hibiken/asynq"
)

type RecoveryService struct {
	stateRepo   *redis.StateRepository
	asynqClient *asynq.Client
}

func NewRecoveryService(stateRepo *redis.StateRepository, asynqClient *asynq.Client) *RecoveryService {
	return &RecoveryService{stateRepo: stateRepo, asynqClient: asynqClient}
}

// RecoverStaleRequests 启动时扫描状态为 dispatched 的任务，重新入队
// dispatched 状态说明任务被某个节点取走但未完成，节点可能已宕机
func (s *RecoveryService) RecoverStaleRequests(ctx context.Context) {
	requestIDs, err := s.stateRepo.ListByStatus(ctx, domain.StatusDispatched)
	if err != nil {
		log.Printf("recovery scan failed: %v", err)
		return
	}

	for _, requestID := range requestIDs {
		// 重新入队，走默认队列
		payload, err := s.stateRepo.GetPayload(ctx, requestID)
		if err != nil {
			log.Printf("recovery: failed to get payload for %s: %v", requestID, err)
			continue
		}

		task, err := tasks.NewInferenceTaskWithQueue(payload, tasks.QueueDefault)
		if err != nil {
			continue
		}

		if _, err := s.asynqClient.Enqueue(task); err != nil {
			log.Printf("recovery: failed to re-enqueue %s: %v", requestID, err)
			continue
		}

		// 重置状态为 pending
		s.stateRepo.SetStatus(ctx, requestID, domain.StatusPending)
		log.Printf("recovery: re-enqueued stale request %s", requestID)
	}
}
