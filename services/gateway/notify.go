package main

import (
	"context"
	"encoding/json"
	"log"

	"github.com/aaron/im/pkg/protocol"
	gatewayPb "github.com/aaron/im/proto/gateway"
)

// NotifyServer implements gateway.NotifyServiceServer.
// It receives push notifications from other services and delivers
// them to the appropriate WebSocket connections.
type NotifyServer struct {
	gatewayPb.UnimplementedNotifyServiceServer
	conns *ConnectionManager
}

func NewNotifyServer(conns *ConnectionManager) *NotifyServer {
	return &NotifyServer{conns: conns}
}

// PushNotification is called by other services (Message, Group, Discovery)
// to push a notification to connected WebSocket clients.
func (n *NotifyServer) PushNotification(ctx context.Context, req *gatewayPb.PushNotificationRequest) (*gatewayPb.PushNotificationResponse, error) {
	wsMsg := protocol.WSMessage{
		Type: req.Type,
		Data: mustMarshal(buildNotifyData(req)),
	}

	payload, err := json.Marshal(wsMsg)
	if err != nil {
		return nil, err
	}

	for _, userID := range req.UserIds {
		n.conns.SendToUser(userID, payload)
	}

	log.Printf("Pushed %s to %d users", req.Type, len(req.UserIds))
	return &gatewayPb.PushNotificationResponse{}, nil
}

func buildNotifyData(req *gatewayPb.PushNotificationRequest) interface{} {
	switch req.Type {
	case protocol.TypeNewMsgNotify:
		return protocol.NewMsgNotifyData{
			ConvID:   req.Data["conv_id"],
			Seq:      parseInt64(req.Data["seq"]),
			SenderID: req.Data["sender_id"],
		}
	case protocol.TypePresenceChange:
		return protocol.PresenceChangeData{
			UserID: req.Data["user_id"],
			Online: req.Data["online"] == "true",
		}
	default:
		return req.Data
	}
}

func parseInt64(s string) int64 {
	var n int64
	for _, c := range s {
		if c >= '0' && c <= '9' {
			n = n*10 + int64(c-'0')
		}
	}
	return n
}

func mustMarshal(v interface{}) json.RawMessage {
	data, _ := json.Marshal(v)
	return data
}