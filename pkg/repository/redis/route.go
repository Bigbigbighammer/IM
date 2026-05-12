package redis

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/aaron/im/pkg/repository"
)

type routeRepository struct {
	rdb *redis.Client
}

func NewRouteRepository(rdb *redis.Client) repository.RouteRepository {
	return &routeRepository{rdb: rdb}
}

func (r *routeRepository) Register(ctx context.Context, userID, deviceID, gatewayAddr string) error {
	key := routeKey(userID)
	err := r.rdb.HSet(ctx, key, deviceID, gatewayAddr).Err()
	if err != nil {
		return fmt.Errorf("register route: %w", err)
	}
	return nil
}

func (r *routeRepository) Unregister(ctx context.Context, userID, deviceID string) error {
	key := routeKey(userID)
	err := r.rdb.HDel(ctx, key, deviceID).Err()
	if err != nil {
		return fmt.Errorf("unregister route: %w", err)
	}
	return nil
}

func (r *routeRepository) Lookup(ctx context.Context, userID string) ([]*repository.RouteEntry, error) {
	key := routeKey(userID)
	result, err := r.rdb.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("lookup route: %w", err)
	}
	entries := make([]*repository.RouteEntry, 0, len(result))
	for deviceID, gatewayAddr := range result {
		entries = append(entries, &repository.RouteEntry{
			DeviceID:    deviceID,
			GatewayAddr: gatewayAddr,
		})
	}
	return entries, nil
}

func (r *routeRepository) BatchLookup(ctx context.Context, userIDs []string) (map[string][]*repository.RouteEntry, error) {
	if len(userIDs) == 0 {
		return make(map[string][]*repository.RouteEntry), nil
	}

	pipe := r.rdb.Pipeline()
	cmds := make(map[string]*redis.MapStringStringCmd, len(userIDs))
	for _, uid := range userIDs {
		cmds[uid] = pipe.HGetAll(ctx, routeKey(uid))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("batch lookup route: %w", err)
	}

	result := make(map[string][]*repository.RouteEntry, len(userIDs))
	for uid, cmd := range cmds {
		data := cmd.Val()
		entries := make([]*repository.RouteEntry, 0, len(data))
		for deviceID, gatewayAddr := range data {
			entries = append(entries, &repository.RouteEntry{
				DeviceID:    deviceID,
				GatewayAddr: gatewayAddr,
			})
		}
		result[uid] = entries
	}
	return result, nil
}

func routeKey(userID string) string {
	return fmt.Sprintf("route:%s", userID)
}
