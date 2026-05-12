package redis

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/aaron/im/pkg/repository"
)

type presenceRepository struct {
	rdb *redis.Client
}

func NewPresenceRepository(rdb *redis.Client) repository.PresenceRepository {
	return &presenceRepository{rdb: rdb}
}

func (r *presenceRepository) SetOnline(ctx context.Context, userID, deviceID, gatewayAddr string) error {
	key := presenceKey(userID)
	err := r.rdb.HSet(ctx, key, deviceID, gatewayAddr).Err()
	if err != nil {
		return fmt.Errorf("set online: %w", err)
	}
	return nil
}

func (r *presenceRepository) SetOffline(ctx context.Context, userID, deviceID string) error {
	key := presenceKey(userID)
	if deviceID == "" {
		err := r.rdb.Del(ctx, key).Err()
		if err != nil {
			return fmt.Errorf("set offline (del): %w", err)
		}
		return nil
	}
	err := r.rdb.HDel(ctx, key, deviceID).Err()
	if err != nil {
		return fmt.Errorf("set offline: %w", err)
	}
	return nil
}

func (r *presenceRepository) GetOnlineDevices(ctx context.Context, userID string) ([]*repository.DeviceInfo, error) {
	key := presenceKey(userID)
	result, err := r.rdb.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("get online devices: %w", err)
	}
	devices := make([]*repository.DeviceInfo, 0, len(result))
	for deviceID, gatewayAddr := range result {
		devices = append(devices, &repository.DeviceInfo{
			DeviceID:    deviceID,
			GatewayAddr: gatewayAddr,
		})
	}
	return devices, nil
}

func (r *presenceRepository) IsOnline(ctx context.Context, userID string) (bool, error) {
	key := presenceKey(userID)
	exists, err := r.rdb.Exists(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("check online: %w", err)
	}
	return exists > 0, nil
}

func (r *presenceRepository) BatchGetOnline(ctx context.Context, userIDs []string) (map[string]bool, error) {
	if len(userIDs) == 0 {
		return make(map[string]bool), nil
	}

	pipe := r.rdb.Pipeline()
	cmds := make(map[string]*redis.IntCmd, len(userIDs))
	for _, uid := range userIDs {
		cmds[uid] = pipe.Exists(ctx, presenceKey(uid))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("batch get online: %w", err)
	}

	result := make(map[string]bool, len(userIDs))
	for uid, cmd := range cmds {
		result[uid] = cmd.Val() > 0
	}
	return result, nil
}

func presenceKey(userID string) string {
	return fmt.Sprintf("presence:%s", userID)
}
