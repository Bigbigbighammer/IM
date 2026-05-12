package main

import (
	"context"
	"fmt"

	"github.com/aaron/im/pkg/grpcclient"
	authPb "github.com/aaron/im/proto/auth"
	discoveryPb "github.com/aaron/im/proto/discovery"
	messagePb "github.com/aaron/im/proto/message"
	presencePb "github.com/aaron/im/proto/presence"
)

// ServiceClients wraps gRPC calls to internal services.
type ServiceClients struct {
	authClient      authPb.AuthServiceClient
	messageClient   messagePb.MessageServiceClient
	presenceClient  presencePb.PresenceServiceClient
	discoveryClient discoveryPb.DiscoveryServiceClient
}

func NewServiceClients(authAddr, messageAddr, presenceAddr, discoveryAddr string) (*ServiceClients, error) {
	authConn, err := grpcclient.DialNoBlock(authAddr)
	if err != nil {
		return nil, fmt.Errorf("dial auth: %w", err)
	}

	messageConn, err := grpcclient.DialNoBlock(messageAddr)
	if err != nil {
		return nil, fmt.Errorf("dial message: %w", err)
	}

	presenceConn, err := grpcclient.DialNoBlock(presenceAddr)
	if err != nil {
		return nil, fmt.Errorf("dial presence: %w", err)
	}

	discoveryConn, err := grpcclient.DialNoBlock(discoveryAddr)
	if err != nil {
		return nil, fmt.Errorf("dial discovery: %w", err)
	}

	return &ServiceClients{
		authClient:      authPb.NewAuthServiceClient(authConn),
		messageClient:   messagePb.NewMessageServiceClient(messageConn),
		presenceClient:  presencePb.NewPresenceServiceClient(presenceConn),
		discoveryClient: discoveryPb.NewDiscoveryServiceClient(discoveryConn),
	}, nil
}

// ---------- Auth ----------

func (c *ServiceClients) VerifyToken(ctx context.Context, token string) (string, error) {
	resp, err := c.authClient.VerifyToken(ctx, &authPb.VerifyTokenRequest{Token: token})
	if err != nil {
		return "", fmt.Errorf("verify token: %w", err)
	}
	if !resp.Valid {
		return "", fmt.Errorf("invalid token")
	}
	return resp.UserId, nil
}

// ---------- Message ----------

func (c *ServiceClients) SendMessage(ctx context.Context, convID, senderID, clientID string, msgType int32, content string) (msgID, seq int64, err error) {
	resp, err := c.messageClient.SendMessage(ctx, &messagePb.SendMessageRequest{
		ConvId:   convID,
		SenderId: senderID,
		ClientId: clientID,
		MsgType:  msgType,
		Content:  content,
	})
	if err != nil {
		return 0, 0, fmt.Errorf("send message: %w", err)
	}
	return resp.MsgId, resp.Seq, nil
}

func (c *ServiceClients) PullMessage(ctx context.Context, convID string, startSeq int64, limit int32) ([]*messagePb.Message, bool, error) {
	resp, err := c.messageClient.PullMessage(ctx, &messagePb.PullMessageRequest{
		ConvId:    convID,
		StartSeq:  startSeq,
		Limit:     limit,
	})
	if err != nil {
		return nil, false, fmt.Errorf("pull message: %w", err)
	}
	return resp.Messages, resp.HasMore, nil
}

func (c *ServiceClients) SendGroupMessage(ctx context.Context, groupID, convID, senderID, clientID string, msgType int32, content string) (msgID, seq int64, err error) {
	resp, err := c.messageClient.SendMessage(ctx, &messagePb.SendMessageRequest{
		ConvId:   convID,
		SenderId: senderID,
		ClientId: clientID,
		MsgType:  msgType,
		Content:  content,
	})
	if err != nil {
		return 0, 0, fmt.Errorf("send group message: %w", err)
	}
	return resp.MsgId, resp.Seq, nil
}

// ---------- Presence ----------

func (c *ServiceClients) SetOnline(ctx context.Context, userID, deviceID, gatewayAddr string) error {
	_, err := c.presenceClient.SetOnline(ctx, &presencePb.SetOnlineRequest{
		UserId:      userID,
		DeviceId:    deviceID,
		GatewayAddr: gatewayAddr,
	})
	return err
}

func (c *ServiceClients) SetOffline(ctx context.Context, userID, deviceID string) error {
	_, err := c.presenceClient.SetOffline(ctx, &presencePb.SetOfflineRequest{
		UserId:   userID,
		DeviceId: deviceID,
	})
	return err
}

// ---------- Discovery ----------

func (c *ServiceClients) RegisterRoute(ctx context.Context, userID, deviceID, gatewayAddr string) error {
	_, err := c.discoveryClient.RegisterRoute(ctx, &discoveryPb.RegisterRouteRequest{
		UserId:      userID,
		DeviceId:    deviceID,
		GatewayAddr: gatewayAddr,
	})
	return err
}

func (c *ServiceClients) DeregisterRoute(ctx context.Context, userID, deviceID string) error {
	_, err := c.discoveryClient.DeregisterRoute(ctx, &discoveryPb.DeregisterRouteRequest{
		UserId:   userID,
		DeviceId: deviceID,
	})
	return err
}