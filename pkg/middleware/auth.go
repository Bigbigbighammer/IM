package middleware

import (
	"context"
	"fmt"
	"strings"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type contextKey string

const (
	// UserIDKey is the context key for the authenticated user ID.
	UserIDKey contextKey = "user_id"

	// authorizationHeader is the gRPC metadata key for the auth token.
	authorizationHeader = "authorization"
	bearerPrefix        = "Bearer "
)

// Claims represents the JWT claims used in the IM system.
type Claims struct {
	jwt.RegisteredClaims
	UserID string `json:"user_id"`
}

// AuthInterceptor returns a gRPC unary interceptor that validates JWT tokens
// and injects the user ID into the context.
func AuthInterceptor(secret []byte) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}

		values := md.Get(authorizationHeader)
		if len(values) == 0 {
			return nil, status.Error(codes.Unauthenticated, "missing authorization token")
		}

		tokenStr := values[0]
		if strings.HasPrefix(tokenStr, bearerPrefix) {
			tokenStr = strings.TrimPrefix(tokenStr, bearerPrefix)
		}

		claims := &Claims{}
		token, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (interface{}, error) {
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
			}
			return secret, nil
		})
		if err != nil {
			return nil, status.Errorf(codes.Unauthenticated, "invalid token: %v", err)
		}
		if !token.Valid {
			return nil, status.Error(codes.Unauthenticated, "invalid token")
		}

		if claims.UserID == "" {
			return nil, status.Error(codes.Unauthenticated, "missing user_id in token")
		}

		newCtx := context.WithValue(ctx, UserIDKey, claims.UserID)
		return handler(newCtx, req)
	}
}

// GetUserID extracts the user ID from the context set by AuthInterceptor.
func GetUserID(ctx context.Context) string {
	if v, ok := ctx.Value(UserIDKey).(string); ok {
		return v
	}
	return ""
}
