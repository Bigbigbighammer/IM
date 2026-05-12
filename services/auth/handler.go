package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/aaron/im/pkg/config"
	"github.com/aaron/im/pkg/repository"
	"github.com/aaron/im/proto/auth"
)

// --- Request / Response types (HTTP only) ---

type registerReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
	Nickname string `json:"nickname"`
}

type registerResp struct {
	UserID string `json:"user_id"`
}

type loginReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
	DeviceID string `json:"device_id"`
}

type loginResp struct {
	UserID string `json:"user_id"`
	Token  string `json:"token"`
}

type errorResp struct {
	Error string `json:"error"`
}

// --- Handlers (HTTP for external REST API) ---

func handleRegister(svc *AuthService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, errorResp{Error: "method not allowed"})
			return
		}
		var req registerReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResp{Error: "invalid request body"})
			return
		}
		if req.Username == "" || req.Password == "" {
			writeJSON(w, http.StatusBadRequest, errorResp{Error: "username and password are required"})
			return
		}
		resp, err := svc.Register(r.Context(), &auth.RegisterRequest{
			Username: req.Username,
			Password: req.Password,
			Nickname: req.Nickname,
		})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResp{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, registerResp{UserID: resp.UserId})
	}
}

func handleLogin(svc *AuthService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, errorResp{Error: "method not allowed"})
			return
		}
		var req loginReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResp{Error: "invalid request body"})
			return
		}
		if req.Username == "" || req.Password == "" {
			writeJSON(w, http.StatusBadRequest, errorResp{Error: "username and password are required"})
			return
		}
		resp, err := svc.Login(r.Context(), &auth.LoginRequest{
			Username: req.Username,
			Password: req.Password,
			DeviceId: req.DeviceID,
		})
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, errorResp{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, loginResp{UserID: resp.UserId, Token: resp.Token})
	}
}

func handleVerify(svc *AuthService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, errorResp{Error: "method not allowed"})
			return
		}
		var req struct {
			Token string `json:"token"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResp{Error: "invalid request body"})
			return
		}
		if req.Token == "" {
			writeJSON(w, http.StatusBadRequest, errorResp{Error: "token is required"})
			return
		}
		resp, err := svc.VerifyToken(r.Context(), &auth.VerifyTokenRequest{Token: req.Token})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, errorResp{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"valid":   resp.Valid,
			"user_id": resp.UserId,
		})
	}
}

func handleGetUser(svc *AuthService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, errorResp{Error: "method not allowed"})
			return
		}
		// Path: /api/user/{id}
		path := r.URL.Path
		parts := strings.Split(strings.TrimPrefix(path, "/api/user/"), "/")
		userID := parts[0]
		if userID == "" {
			writeJSON(w, http.StatusBadRequest, errorResp{Error: "user id is required"})
			return
		}
		resp, err := svc.GetUserInfo(r.Context(), &auth.GetUserInfoRequest{UserId: userID})
		if err != nil {
			writeJSON(w, http.StatusNotFound, errorResp{Error: err.Error()})
			return
		}
		type userInfoHTTP struct {
			UserID   string `json:"user_id"`
			Username string `json:"username"`
			Nickname string `json:"nickname"`
			Avatar   string `json:"avatar"`
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"user": userInfoHTTP{
				UserID:   resp.User.UserId,
				Username: resp.User.Username,
				Nickname: resp.User.Nickname,
				Avatar:   resp.User.Avatar,
			},
		})
	}
}

// writeJSON writes a JSON response.
func writeJSON(w http.ResponseWriter, statusCode int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(v)
}

// --- Database initialization ---

func initMySQL(cfg *config.Config) (*sql.DB, error) {
	db, err := sql.Open("mysql", cfg.MySQL.DSN)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(cfg.MySQL.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MySQL.MaxIdleConns)
	db.SetConnMaxLifetime(time.Duration(cfg.MySQL.ConnMaxLifetime) * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		return nil, err
	}
	return db, nil
}

// ensure repository.User is available for handler conversion
var _ = (*repository.User)(nil)
