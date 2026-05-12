package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"

	"github.com/aaron/im/pkg/repository"
	"github.com/aaron/im/proto/discovery"
	"github.com/aaron/im/proto/presence"
)

// PresenceChangeEvent is the Kafka event payload for presence changes.
type PresenceChangeEvent struct {
	UserID    string `json:"user_id"`
	DeviceID  string `json:"device_id"`
	Gateway   string `json:"gateway_addr"`
	Online    bool   `json:"online"`
	Timestamp int64  `json:"timestamp"`
}

// PresenceService handles user online/offline status.
type PresenceService struct {
	presence.UnimplementedPresenceServiceServer

	repo            repository.PresenceRepository
	kafkaProd       sarama.SyncProducer
	discoveryClient discovery.DiscoveryServiceClient
}

// NewPresenceService creates a new PresenceService.
func NewPresenceService(repo repository.PresenceRepository, prod sarama.SyncProducer, discoveryClient discovery.DiscoveryServiceClient) *PresenceService {
	return &PresenceService{
		repo:            repo,
		kafkaProd:       prod,
		discoveryClient: discoveryClient,
	}
}

// SetOnline sets a user device as online.
// 1. Write to Redis presence:{userID} hash
// 2. Publish Kafka event to "presence-change" topic
// 3. Register route to Discovery service via gRPC
func (s *PresenceService) SetOnline(ctx context.Context, req *presence.SetOnlineRequest) (*presence.SetOnlineResponse, error) {
	// 1. Write presence to Redis
	if err := s.repo.SetOnline(ctx, req.GetUserId(), req.GetDeviceId(), req.GetGatewayAddr()); err != nil {
		return nil, fmt.Errorf("set online: %w", err)
	}

	// 2. Publish Kafka event
	event := PresenceChangeEvent{
		UserID:    req.GetUserId(),
		DeviceID:  req.GetDeviceId(),
		Gateway:   req.GetGatewayAddr(),
		Online:    true,
		Timestamp: time.Now().UnixMilli(),
	}
	if err := s.publishEvent(event); err != nil {
		log.Printf("WARN: failed to publish online event: %v", err)
	}

	// 3. Register route to Discovery service via gRPC (best-effort)
	_, err := s.discoveryClient.RegisterRoute(ctx, &discovery.RegisterRouteRequest{
		UserId:      req.GetUserId(),
		DeviceId:    req.GetDeviceId(),
		GatewayAddr: req.GetGatewayAddr(),
	})
	if err != nil {
		log.Printf("WARN: failed to register route to discovery: %v", err)
	}

	return &presence.SetOnlineResponse{}, nil
}

// SetOffline sets a user device as offline.
// 1. Delete the device from Redis
// 2. If the user has no other devices online, publish offline event
// 3. Unregister route from Discovery via gRPC
func (s *PresenceService) SetOffline(ctx context.Context, req *presence.SetOfflineRequest) (*presence.SetOfflineResponse, error) {
	// 1. Remove device from Redis
	if err := s.repo.SetOffline(ctx, req.GetUserId(), req.GetDeviceId()); err != nil {
		return nil, fmt.Errorf("set offline: %w", err)
	}

	// 2. Check if user still has other devices online; if not, publish offline event
	devices, err := s.repo.GetOnlineDevices(ctx, req.GetUserId())
	if err != nil {
		log.Printf("WARN: failed to check remaining devices: %v", err)
	}
	if len(devices) == 0 {
		event := PresenceChangeEvent{
			UserID:    req.GetUserId(),
			DeviceID:  req.GetDeviceId(),
			Online:    false,
			Timestamp: time.Now().UnixMilli(),
		}
		if err := s.publishEvent(event); err != nil {
			log.Printf("WARN: failed to publish offline event: %v", err)
		}
	}

	// 3. Unregister route from Discovery via gRPC (best-effort)
	_, err = s.discoveryClient.DeregisterRoute(ctx, &discovery.DeregisterRouteRequest{
		UserId:   req.GetUserId(),
		DeviceId: req.GetDeviceId(),
	})
	if err != nil {
		log.Printf("WARN: failed to unregister route from discovery: %v", err)
	}

	return &presence.SetOfflineResponse{}, nil
}

// GetOnlineDevices returns the list of online devices for a user.
func (s *PresenceService) GetOnlineDevices(ctx context.Context, req *presence.GetOnlineDevicesRequest) (*presence.GetOnlineDevicesResponse, error) {
	devices, err := s.repo.GetOnlineDevices(ctx, req.GetUserId())
	if err != nil {
		return nil, fmt.Errorf("get online devices: %w", err)
	}

	pbDevices := make([]*presence.DeviceInfo, 0, len(devices))
	for _, d := range devices {
		pbDevices = append(pbDevices, &presence.DeviceInfo{
			DeviceId:    d.DeviceID,
			GatewayAddr: d.GatewayAddr,
		})
	}
	return &presence.GetOnlineDevicesResponse{Devices: pbDevices}, nil
}

// IsOnline checks whether a user is online.
func (s *PresenceService) IsOnline(ctx context.Context, req *presence.IsOnlineRequest) (*presence.IsOnlineResponse, error) {
	online, err := s.repo.IsOnline(ctx, req.GetUserId())
	if err != nil {
		return nil, fmt.Errorf("is online: %w", err)
	}
	return &presence.IsOnlineResponse{Online: online}, nil
}

// BatchGetOnline returns the online status of multiple users.
func (s *PresenceService) BatchGetOnline(ctx context.Context, req *presence.BatchGetOnlineRequest) (*presence.BatchGetOnlineResponse, error) {
	onlineMap, err := s.repo.BatchGetOnline(ctx, req.GetUserIds())
	if err != nil {
		return nil, fmt.Errorf("batch get online: %w", err)
	}
	return &presence.BatchGetOnlineResponse{OnlineMap: onlineMap}, nil
}

// publishEvent sends a presence change event to Kafka.
func (s *PresenceService) publishEvent(event PresenceChangeEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	msg := &sarama.ProducerMessage{
		Topic: "presence-change",
		Key:   sarama.StringEncoder(event.UserID),
		Value: sarama.ByteEncoder(data),
	}
	_, _, err = s.kafkaProd.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("send kafka message: %w", err)
	}
	return nil
}
