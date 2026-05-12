package main

import (
	"context"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"

	"github.com/aaron/im/pkg/idgen"
	"github.com/aaron/im/pkg/repository"
	"github.com/aaron/im/proto/auth"
)

// AuthService handles user authentication.
type AuthService struct {
	auth.UnimplementedAuthServiceServer

	userRepo  repository.UserRepository
	idGen     *idgen.Snowflake
	secret    string // JWT signing key
	tokenTTL  time.Duration
}

// NewAuthService creates a new AuthService.
func NewAuthService(userRepo repository.UserRepository, idGen *idgen.Snowflake, secret string) *AuthService {
	return &AuthService{
		userRepo: userRepo,
		idGen:    idGen,
		secret:   secret,
		tokenTTL: 24 * time.Hour,
	}
}

// Register creates a new user account.
// 1. Check if username already exists
// 2. Hash password with bcrypt
// 3. Generate user_id (Snowflake ID)
// 4. Write to t_user
// Returns the new user_id.
func (s *AuthService) Register(ctx context.Context, req *auth.RegisterRequest) (*auth.RegisterResponse, error) {
	username := req.GetUsername()
	password := req.GetPassword()
	nickname := req.GetNickname()

	// 1. Check if username already exists
	existing, err := s.userRepo.GetUserByUsername(ctx, username)
	if err != nil {
		return nil, fmt.Errorf("check username: %w", err)
	}
	if existing != nil {
		return nil, fmt.Errorf("username already exists")
	}

	// 2. Hash password with bcrypt
	hashedPwd, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}

	// 3. Generate user_id
	userID := fmt.Sprintf("%d", s.idGen.NextID())

	// 4. Create user record
	now := time.Now()
	user := &repository.User{
		ID:        userID,
		Username:  username,
		Password:  string(hashedPwd),
		Nickname:  nickname,
		Avatar:    "",
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := s.userRepo.CreateUser(ctx, user); err != nil {
		return nil, fmt.Errorf("create user: %w", err)
	}

	return &auth.RegisterResponse{UserId: userID}, nil
}

// Login authenticates a user and returns a JWT token.
// 1. Query user by username
// 2. Verify password
// 3. Generate JWT token (contains user_id, expires in 24h)
// Returns user_id and token.
func (s *AuthService) Login(ctx context.Context, req *auth.LoginRequest) (*auth.LoginResponse, error) {
	username := req.GetUsername()
	password := req.GetPassword()

	// 1. Query user
	user, err := s.userRepo.GetUserByUsername(ctx, username)
	if err != nil {
		return nil, fmt.Errorf("get user: %w", err)
	}
	if user == nil {
		return nil, fmt.Errorf("user not found")
	}

	// 2. Verify password
	if err := bcrypt.CompareHashAndPassword([]byte(user.Password), []byte(password)); err != nil {
		return nil, fmt.Errorf("invalid password")
	}

	// 3. Generate JWT token
	token, err := s.generateToken(user.ID)
	if err != nil {
		return nil, fmt.Errorf("generate token: %w", err)
	}

	return &auth.LoginResponse{UserId: user.ID, Token: token}, nil
}

// VerifyToken validates a JWT token and returns the user_id.
func (s *AuthService) VerifyToken(ctx context.Context, req *auth.VerifyTokenRequest) (*auth.VerifyTokenResponse, error) {
	tokenStr := req.GetToken()
	claims := &jwt.RegisteredClaims{}
	token, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return []byte(s.secret), nil
	})
	if err != nil {
		return &auth.VerifyTokenResponse{Valid: false}, nil
	}
	if !token.Valid {
		return &auth.VerifyTokenResponse{Valid: false}, nil
	}

	// Extract user_id from the subject claim
	userID := claims.Subject
	if userID == "" {
		return &auth.VerifyTokenResponse{Valid: false}, nil
	}

	return &auth.VerifyTokenResponse{Valid: true, UserId: userID}, nil
}

// GetUserInfo returns user information by ID.
func (s *AuthService) GetUserInfo(ctx context.Context, req *auth.GetUserInfoRequest) (*auth.GetUserInfoResponse, error) {
	user, err := s.userRepo.GetUserByID(ctx, req.GetUserId())
	if err != nil {
		return nil, fmt.Errorf("get user: %w", err)
	}
	if user == nil {
		return nil, fmt.Errorf("user not found")
	}
	return &auth.GetUserInfoResponse{
		User: &auth.UserInfo{
			UserId:   user.ID,
			Username: user.Username,
			Nickname: user.Nickname,
			Avatar:   user.Avatar,
		},
	}, nil
}

// generateToken creates a signed JWT token for the given user.
func (s *AuthService) generateToken(userID string) (string, error) {
	now := time.Now()
	claims := &jwt.RegisteredClaims{
		Subject:   userID,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(s.tokenTTL)),
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString([]byte(s.secret))
}
