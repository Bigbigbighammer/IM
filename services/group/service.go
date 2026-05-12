package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/aaron/im/pkg/idgen"
	"github.com/aaron/im/pkg/repository"

	group "github.com/aaron/im/proto/group"
)

// ---------- service ----------

type GroupService struct {
	group.UnimplementedGroupServiceServer

	groupRepo repository.GroupRepository
	idgen     *idgen.Snowflake
	db        *sql.DB // for transactional group + conversation creation
}

func NewGroupService(
	groupRepo repository.GroupRepository,
	idgen *idgen.Snowflake,
	db *sql.DB,
) *GroupService {
	return &GroupService{
		groupRepo: groupRepo,
		idgen:     idgen,
		db:        db,
	}
}

// CreateGroup creates a group and its conversation.
// Steps:
//  1. Generate group_id via snowflake
//  2. Insert into t_group
//  3. Add all members to t_group_member
//  4. Create a group conversation in t_conversation + t_conversation_member
func (s *GroupService) CreateGroup(ctx context.Context, req *group.CreateGroupRequest) (*group.CreateGroupResponse, error) {
	groupID := fmt.Sprintf("g%d", s.idgen.NextID())
	now := time.Now()

	g := &repository.Group{
		ID:         groupID,
		Name:       req.Name,
		OwnerID:    req.OwnerId,
		MaxMembers: 500,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	// Ensure owner is in member list
	memberSet := make(map[string]struct{})
	for _, m := range req.MemberIds {
		memberSet[m] = struct{}{}
	}
	memberSet[req.OwnerId] = struct{}{}

	// Use a transaction for atomicity
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	// Insert group
	_, err = tx.ExecContext(ctx,
		`INSERT INTO t_group (id, name, owner_id, max_members, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)`,
		g.ID, g.Name, g.OwnerID, g.MaxMembers, g.CreatedAt, g.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("insert group: %w", err)
	}

	// Insert members
	for uid := range memberSet {
		role := int32(0) // member
		if uid == req.OwnerId {
			role = 2 // owner
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO t_group_member (group_id, user_id, role, join_at) VALUES (?, ?, ?, ?)`,
			groupID, uid, role, now,
		)
		if err != nil {
			return nil, fmt.Errorf("insert member %s: %w", uid, err)
		}
	}

	// Create group conversation
	convID := fmt.Sprintf("conv_%s", groupID)
	_, err = tx.ExecContext(ctx,
		`INSERT INTO t_conversation (id, type, group_id, created_at) VALUES (?, 2, ?, ?)`,
		convID, groupID, now,
	)
	if err != nil {
		return nil, fmt.Errorf("insert conversation: %w", err)
	}

	// Add all members to conversation_member
	for uid := range memberSet {
		_, err = tx.ExecContext(ctx,
			`INSERT INTO t_conversation_member (conv_id, user_id, join_at) VALUES (?, ?, ?)`,
			convID, uid, now,
		)
		if err != nil {
			return nil, fmt.Errorf("insert conversation member %s: %w", uid, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit tx: %w", err)
	}

	return &group.CreateGroupResponse{GroupId: groupID}, nil
}

// GetGroup retrieves group info along with member list.
func (s *GroupService) GetGroup(ctx context.Context, req *group.GetGroupRequest) (*group.GetGroupResponse, error) {
	g, err := s.groupRepo.GetGroup(ctx, req.GroupId)
	if err != nil {
		return nil, fmt.Errorf("get group: %w", err)
	}
	if g == nil {
		return nil, fmt.Errorf("group not found")
	}

	members, err := s.groupRepo.GetMembers(ctx, req.GroupId)
	if err != nil {
		return nil, fmt.Errorf("get members: %w", err)
	}

	memberIDs := make([]string, 0, len(members))
	for _, m := range members {
		memberIDs = append(memberIDs, m.UserID)
	}

	return &group.GetGroupResponse{
		Group: &group.GroupInfo{
			GroupId:     g.ID,
			Name:        g.Name,
			OwnerId:     g.OwnerID,
			MemberCount: int32(len(members)),
			MemberIds:   memberIDs,
		},
	}, nil
}

// AddMember adds a user to the group and its conversation.
func (s *GroupService) AddMember(ctx context.Context, req *group.AddMemberRequest) (*group.AddMemberResponse, error) {
	now := time.Now()

	member := &repository.GroupMember{
		GroupID: req.GroupId,
		UserID:  req.UserId,
		Role:    0, // regular member
		JoinAt:  now,
	}
	if err := s.groupRepo.AddMember(ctx, member); err != nil {
		return nil, fmt.Errorf("add member: %w", err)
	}

	// Add to conversation member
	convID := fmt.Sprintf("conv_%s", req.GroupId)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO t_conversation_member (conv_id, user_id, join_at) VALUES (?, ?, ?)`,
		convID, req.UserId, now,
	)
	if err != nil {
		return nil, fmt.Errorf("add conversation member: %w", err)
	}

	return &group.AddMemberResponse{}, nil
}

// RemoveMember removes a user from the group and its conversation.
func (s *GroupService) RemoveMember(ctx context.Context, req *group.RemoveMemberRequest) (*group.RemoveMemberResponse, error) {
	if err := s.groupRepo.RemoveMember(ctx, req.GroupId, req.UserId); err != nil {
		return nil, fmt.Errorf("remove member: %w", err)
	}

	// Remove from conversation member
	convID := fmt.Sprintf("conv_%s", req.GroupId)
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM t_conversation_member WHERE conv_id = ? AND user_id = ?`,
		convID, req.UserId,
	)
	if err != nil {
		return nil, fmt.Errorf("remove conversation member: %w", err)
	}

	return &group.RemoveMemberResponse{}, nil
}

// GetGroupMembers returns the member IDs of a group.
func (s *GroupService) GetGroupMembers(ctx context.Context, req *group.GetGroupMembersRequest) (*group.GetGroupMembersResponse, error) {
	members, err := s.groupRepo.GetMembers(ctx, req.GroupId)
	if err != nil {
		return nil, fmt.Errorf("get members: %w", err)
	}

	memberIDs := make([]string, 0, len(members))
	for _, m := range members {
		memberIDs = append(memberIDs, m.UserID)
	}

	return &group.GetGroupMembersResponse{MemberIds: memberIDs}, nil
}
