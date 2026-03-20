package service

import (
	"context"
	"fmt"
	"llm-gateway/internal/domain"
	"llm-gateway/internal/infra/redis"
	"llm-gateway/internal/tasks"
	"log"
	"time"

	"github.com/hibiken/asynq"
	goredis "github.com/redis/go-redis/v9"
)

type RecoveryService struct {
	stateRepo   *redis.StateRepository
	asynqClient *asynq.Client
	redisClient *goredis.Client
}

func NewRecoveryService(stateRepo *redis.StateRepository, asynqClient *asynq.Client, redisClient *goredis.Client) *RecoveryService {
	return &RecoveryService{stateRepo: stateRepo, asynqClient: asynqClient, redisClient: redisClient}
}

func (s *RecoveryService) RecoverStaleRequests(ctx context.Context) {
	requestIDs, err := s.stateRepo.ListByStatus(ctx, domain.StatusDispatched)
	if err != nil {
		log.Printf("recovery scan failed: %v", err)
		return
	}
	for _, requestID := range requestIDs {
		s.recoverOne(ctx, requestID)
	}
}

func (s *RecoveryService) recoverOne(ctx context.Context, requestID string) {
	lockKey := fmt.Sprintf("recovery:lock:%s", requestID)
	locked, err := s.redisClient.SetNX(ctx, lockKey, "1", 30*time.Second).Result()
	if err != nil || !locked {
		return
	}

	payload, err := s.stateRepo.GetPayload(ctx, requestID)
	if err != nil {
		log.Printf("recovery: failed to get payload for %s: %v", requestID, err)
		return
	}

	task, err := tasks.NewInferenceTaskWithQueue(payload, tasks.QueueDefault)
	if err != nil {
		return
	}

	if _, err := s.asynqClient.Enqueue(task); err != nil {
		log.Printf("recovery: failed to re-enqueue %s: %v", requestID, err)
		return
	}

	s.stateRepo.SetStatus(ctx, requestID, domain.StatusPending)
	log.Printf("recovery: re-enqueued stale request %s", requestID)
}
