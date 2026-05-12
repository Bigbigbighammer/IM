package main

import (
	"context"
	"fmt"
	"log"

	"github.com/aaron/im/proto/push"
)

// PushService handles push notification delivery.
type PushService struct {
	push.UnimplementedPushServiceServer
}

// NewPushService creates a new PushService.
func NewPushService() *PushService {
	return &PushService{}
}

// PushNotification sends a push notification to a user.
// Currently logs the notification and returns success.
// In a production system, this would integrate with APNs, FCM, etc.
func (s *PushService) PushNotification(ctx context.Context, req *push.PushNotificationRequest) (*push.PushNotificationResponse, error) {
	log.Printf("Push notification: user=%s title=%s body=%s extra=%v", req.GetUserId(), req.GetTitle(), req.GetBody(), req.GetExtra())
	if req.GetUserId() == "" {
		return nil, fmt.Errorf("user_id is required")
	}
	return &push.PushNotificationResponse{Success: true}, nil
}
