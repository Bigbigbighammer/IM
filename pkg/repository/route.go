package repository

import "context"

type RouteEntry struct {
	DeviceID    string
	GatewayAddr string
}

type RouteRepository interface {
	Register(ctx context.Context, userID, deviceID, gatewayAddr string) error
	Unregister(ctx context.Context, userID, deviceID string) error
	Lookup(ctx context.Context, userID string) ([]*RouteEntry, error)
	BatchLookup(ctx context.Context, userIDs []string) (map[string][]*RouteEntry, error)
}
