package mysql

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/aaron/im/pkg/repository"
)

type userRepository struct {
	db *sql.DB
}

func NewUserRepository(db *sql.DB) repository.UserRepository {
	return &userRepository{db: db}
}

func (r *userRepository) CreateUser(ctx context.Context, user *repository.User) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO t_user (id, username, password, nickname, avatar, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		user.ID, user.Username, user.Password, user.Nickname, user.Avatar, user.CreatedAt, user.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("create user: %w", err)
	}
	return nil
}

func (r *userRepository) GetUserByID(ctx context.Context, userID string) (*repository.User, error) {
	user := &repository.User{}
	err := r.db.QueryRowContext(ctx,
		`SELECT id, username, password, nickname, avatar, created_at, updated_at FROM t_user WHERE id = ?`,
		userID,
	).Scan(&user.ID, &user.Username, &user.Password, &user.Nickname, &user.Avatar, &user.CreatedAt, &user.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get user by id: %w", err)
	}
	return user, nil
}

func (r *userRepository) GetUserByUsername(ctx context.Context, username string) (*repository.User, error) {
	user := &repository.User{}
	err := r.db.QueryRowContext(ctx,
		`SELECT id, username, password, nickname, avatar, created_at, updated_at FROM t_user WHERE username = ?`,
		username,
	).Scan(&user.ID, &user.Username, &user.Password, &user.Nickname, &user.Avatar, &user.CreatedAt, &user.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get user by username: %w", err)
	}
	return user, nil
}

func (r *userRepository) UpdateUser(ctx context.Context, user *repository.User) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE t_user SET username = ?, password = ?, nickname = ?, avatar = ?, updated_at = ? WHERE id = ?`,
		user.Username, user.Password, user.Nickname, user.Avatar, user.UpdatedAt, user.ID,
	)
	if err != nil {
		return fmt.Errorf("update user: %w", err)
	}
	return nil
}
