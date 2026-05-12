package repository

import (
	"context"
	"time"
)

type Group struct {
	ID         string
	Name       string
	OwnerID    string
	MaxMembers int
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

type GroupMember struct {
	GroupID string
	UserID  string
	Role    int32 // 0:member 1:admin 2:owner
	JoinAt  time.Time
}

type GroupRepository interface {
	CreateGroup(ctx context.Context, group *Group) error
	GetGroup(ctx context.Context, groupID string) (*Group, error)
	AddMember(ctx context.Context, member *GroupMember) error
	RemoveMember(ctx context.Context, groupID, userID string) error
	GetMembers(ctx context.Context, groupID string) ([]*GroupMember, error)
}
