package service

import (
	"context"
	"errors"
	"llm-gateway/internal/domain"
	"llm-gateway/internal/infra/persistence"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

type AuthService struct {
	userRepo  *persistence.UserRepository
	jwtSecret string
}

func NewAuthService(userRepo *persistence.UserRepository, jwtSecret string) *AuthService {
	return &AuthService{userRepo: userRepo, jwtSecret: jwtSecret}
}

// Register 注册新用户
// 检查用户名是否重复，密码用 bcrypt 加密后存库
func (s *AuthService) Register(ctx context.Context, username, password string) error {
	// 检查用户名是否已存在
	exists, err := s.userRepo.ExistsByUsername(ctx, username)
	if err != nil {
		return err
	}
	if exists {
		return errors.New("username already exists")
	}

	// bcrypt 加密密码，cost=12 是安全和性能的平衡点
	hashed, err := bcrypt.GenerateFromPassword([]byte(password), 12)
	if err != nil {
		return err
	}

	return s.userRepo.Create(ctx, &domain.User{
		Username: username,
		Password: string(hashed),
	})
}

// Login 验证用户名密码，返回 JWT token
func (s *AuthService) Login(ctx context.Context, username, password string) (string, error) {
	user, err := s.userRepo.FindByUsername(ctx, username)
	if err != nil {
		return "", errors.New("invalid credentials")
	}

	// 比对密码
	if err := bcrypt.CompareHashAndPassword([]byte(user.Password), []byte(password)); err != nil {
		return "", errors.New("invalid credentials")
	}

	// 生成 JWT，有效期 24 小时
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"user_id": user.ID,
		"exp":     time.Now().Add(24 * time.Hour).Unix(),
	})

	return token.SignedString([]byte(s.jwtSecret))
}
