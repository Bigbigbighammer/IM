package mysql

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/aaron/im/pkg/repository"
)

type groupRepository struct {
	db *sql.DB
}

func NewGroupRepository(db *sql.DB) repository.GroupRepository {
	return &groupRepository{db: db}
}

func (r *groupRepository) CreateGroup(ctx context.Context, group *repository.Group) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO t_group (id, name, owner_id, max_members, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)`,
		group.ID, group.Name, group.OwnerID, group.MaxMembers, group.CreatedAt, group.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("create group: %w", err)
	}
	return nil
}

func (r *groupRepository) GetGroup(ctx context.Context, groupID string) (*repository.Group, error) {
	group := &repository.Group{}
	err := r.db.QueryRowContext(ctx,
		`SELECT id, name, owner_id, max_members, created_at, updated_at FROM t_group WHERE id = ?`,
		groupID,
	).Scan(&group.ID, &group.Name, &group.OwnerID, &group.MaxMembers, &group.CreatedAt, &group.UpdatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get group: %w", err)
	}
	return group, nil
}

func (r *groupRepository) AddMember(ctx context.Context, member *repository.GroupMember) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO t_group_member (group_id, user_id, role, join_at) VALUES (?, ?, ?, ?)`,
		member.GroupID, member.UserID, member.Role, member.JoinAt,
	)
	if err != nil {
		return fmt.Errorf("add member: %w", err)
	}
	return nil
}

func (r *groupRepository) RemoveMember(ctx context.Context, groupID, userID string) error {
	_, err := r.db.ExecContext(ctx,
		`DELETE FROM t_group_member WHERE group_id = ? AND user_id = ?`,
		groupID, userID,
	)
	if err != nil {
		return fmt.Errorf("remove member: %w", err)
	}
	return nil
}

func (r *groupRepository) GetMembers(ctx context.Context, groupID string) ([]*repository.GroupMember, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT group_id, user_id, role, join_at FROM t_group_member WHERE group_id = ?`,
		groupID,
	)
	if err != nil {
		return nil, fmt.Errorf("get members: %w", err)
	}
	defer rows.Close()

	var members []*repository.GroupMember
	for rows.Next() {
		m := &repository.GroupMember{}
		if err := rows.Scan(&m.GroupID, &m.UserID, &m.Role, &m.JoinAt); err != nil {
			return nil, fmt.Errorf("scan member: %w", err)
		}
		members = append(members, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate members: %w", err)
	}
	return members, nil
}
