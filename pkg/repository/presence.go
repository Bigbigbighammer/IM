package repository

import "context"

type DeviceInfo struct {
	DeviceID    string
	GatewayAddr string
}

type PresenceRepository interface {
	SetOnline(ctx context.Context, userID, deviceID, gatewayAddr string) error
	SetOffline(ctx context.Context, userID, deviceID string) error
	GetOnlineDevices(ctx context.Context, userID string) ([]*DeviceInfo, error)
	IsOnline(ctx context.Context, userID string) (bool, error)
	BatchGetOnline(ctx context.Context, userIDs []string) (map[string]bool, error)
}
