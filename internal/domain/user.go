package domain

import "time"

type User struct {
	ID        uint   `gorm:"primaryKey"`
	Username  string `gorm:"uniqueIndex;not null;size:64"`
	Password  string `gorm:"not null;size:255"`
	CreatedAt time.Time
}
