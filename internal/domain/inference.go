package domain

import "time"

type InferenceStatus string

const (
	StatusPending    InferenceStatus = "pending"
	StatusDispatched InferenceStatus = "dispatched"
	StatusStreaming  InferenceStatus = "streaming"
	StatusCompleted  InferenceStatus = "completed"
	StatusFailed     InferenceStatus = "failed"
)

type InferenceRequest struct {
	ID        string `gorm:"primaryKey"`
	UserID    uint   `gorm:"index"`
	Prompt    string `gorm:"type:text"`
	Model     string
	Priority  int
	Status    InferenceStatus `gorm:"default:pending"`
	Result    string          `gorm:"type:text"`
	CreatedAt time.Time
	UpdatedAt time.Time
}
