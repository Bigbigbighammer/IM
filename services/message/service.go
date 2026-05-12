package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
	"github.com/aaron/im/pkg/idgen"
	"github.com/aaron/im/pkg/repository"

	discovery "github.com/aaron/im/proto/discovery"
	gateway "github.com/aaron/im/proto/gateway"
	message "github.com/aaron/im/proto/message"
)

// ---------- Kafka diffusion message ----------

type GroupDiffusionMsg struct {
	GroupID  string `json:"group_id"`
	ConvID   string `json:"conv_id"`
	MsgID    int64  `json:"msg_id"`
	Seq      int64  `json:"seq"`
	SenderID string `json:"sender_id"`
}

// ---------- service ----------

type MessageService struct {
	message.UnimplementedMessageServiceServer

	msgRepo   repository.MessageRepository
	seqRepo   repository.SeqRepository
	idgen     *idgen.Snowflake
	kafkaProd sarama.SyncProducer

	discoveryClient discovery.DiscoveryServiceClient
	notifyClient    gateway.NotifyServiceClient
}

func NewMessageService(
	msgRepo repository.MessageRepository,
	seqRepo repository.SeqRepository,
	idgen *idgen.Snowflake,
	kafkaProd sarama.SyncProducer,
	discoveryClient discovery.DiscoveryServiceClient,
	notifyClient gateway.NotifyServiceClient,
) *MessageService {
	return &MessageService{
		msgRepo:         msgRepo,
		seqRepo:         seqRepo,
		idgen:           idgen,
		kafkaProd:       kafkaProd,
		discoveryClient: discoveryClient,
		notifyClient:    notifyClient,
	}
}

// SendMessage sends a 1-to-1 message.
// Steps: generate msg_id -> allocate seq -> write MySQL -> lookup receiver route -> push notify.
func (s *MessageService) SendMessage(ctx context.Context, req *message.SendMessageRequest) (*message.SendMessageResponse, error) {
	msgID := s.idgen.NextID()
	seq, err := s.seqRepo.NextSeq(ctx, req.ConvId)
	if err != nil {
		return nil, fmt.Errorf("allocate seq: %w", err)
	}

	msg := &repository.Message{
		MsgID:     msgID,
		ConvID:    req.ConvId,
		Seq:       seq,
		SenderID:  req.SenderId,
		MsgType:   req.MsgType,
		Content:   req.Content,
		ClientID:  req.ClientId,
		CreatedAt: time.Now(),
	}

	if err := s.msgRepo.SaveMessage(ctx, msg); err != nil {
		return nil, fmt.Errorf("save message: %w", err)
	}

	// Determine the receiver: for a private conversation the conv_id encodes both parties.
	// We look up all routes for the conversation and push to everyone except the sender.
	routes, err := s.lookupConvRoutes(ctx, req.ConvId)
	if err != nil {
		log.Printf("lookup routes for conv %s: %v", req.ConvId, err)
		// non-fatal: message is persisted, receiver can pull later
	} else {
		s.pushNotifyToRoutes(ctx, routes, req.SenderId, req.ConvId, seq, req.SenderId)
	}

	return &message.SendMessageResponse{
		MsgId:  msgID,
		Seq:    seq,
		ConvId: req.ConvId,
	}, nil
}

// PullMessage pulls incremental messages for a conversation.
func (s *MessageService) PullMessage(ctx context.Context, req *message.PullMessageRequest) (*message.PullMessageResponse, error) {
	limit := req.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}

	// Fetch limit+1 to determine has_more
	msgs, err := s.msgRepo.GetMessagesBySeq(ctx, req.ConvId, req.StartSeq, limit+1)
	if err != nil {
		return nil, fmt.Errorf("get messages: %w", err)
	}

	hasMore := len(msgs) > int(limit)
	if hasMore {
		msgs = msgs[:limit]
	}

	items := make([]*message.Message, 0, len(msgs))
	for _, m := range msgs {
		items = append(items, &message.Message{
			MsgId:    m.MsgID,
			ConvId:   m.ConvID,
			Seq:      m.Seq,
			SenderId: m.SenderID,
			MsgType:  m.MsgType,
			Content:  m.Content,
			ClientId: m.ClientID,
		})
	}

	return &message.PullMessageResponse{
		Messages: items,
		HasMore:  hasMore,
	}, nil
}

// NotifyNewMessage is called by other services to trigger a notification push.
func (s *MessageService) NotifyNewMessage(ctx context.Context, req *message.NotifyNewMessageRequest) (*message.NotifyNewMessageResponse, error) {
	// Lookup routes for the conversation and push notifications
	routes, err := s.lookupConvRoutes(ctx, req.ConvId)
	if err != nil {
		log.Printf("lookup routes for conv %s: %v", req.ConvId, err)
		return &message.NotifyNewMessageResponse{}, nil
	}

	s.pushNotifyToRoutes(ctx, routes, req.SenderId, req.ConvId, req.Seq, req.SenderId)
	return &message.NotifyNewMessageResponse{}, nil
}

// SendGroupMessage sends a group message and publishes a Kafka diffusion event.
func (s *MessageService) SendGroupMessage(ctx context.Context, req *message.SendMessageRequest) (*message.SendMessageResponse, error) {
	msgID := s.idgen.NextID()
	seq, err := s.seqRepo.NextSeq(ctx, req.ConvId)
	if err != nil {
		return nil, fmt.Errorf("allocate seq: %w", err)
	}

	msg := &repository.Message{
		MsgID:     msgID,
		ConvID:    req.ConvId,
		Seq:       seq,
		SenderID:  req.SenderId,
		MsgType:   req.MsgType,
		Content:   req.Content,
		ClientID:  req.ClientId,
		CreatedAt: time.Now(),
	}

	if err := s.msgRepo.SaveMessage(ctx, msg); err != nil {
		return nil, fmt.Errorf("save message: %w", err)
	}

	// Publish group diffusion event to Kafka
	diffMsg := GroupDiffusionMsg{
		GroupID:  req.ConvId, // group messages use conv_id as group identifier context
		ConvID:   req.ConvId,
		MsgID:    msgID,
		Seq:      seq,
		SenderID: req.SenderId,
	}
	payload, _ := json.Marshal(diffMsg)
	kafkaMsg := &sarama.ProducerMessage{
		Topic: "group-diffusion",
		Key:   sarama.StringEncoder(req.ConvId),
		Value: sarama.ByteEncoder(payload),
	}
	if _, _, err := s.kafkaProd.SendMessage(kafkaMsg); err != nil {
		log.Printf("kafka send group-diffusion: %v", err)
		// non-fatal: message is persisted, members can pull later
	}

	return &message.SendMessageResponse{
		MsgId:  msgID,
		Seq:    seq,
		ConvId: req.ConvId,
	}, nil
}

// ---------- internal helpers ----------

// lookupConvRoutes calls the Discovery service to find routes for all devices
// belonging to users in a conversation. For private conversations we derive
// the peer user_id from the conv_id convention (conv_id = "u1:u2" sorted).
// We simply look up both participants.
func (s *MessageService) lookupConvRoutes(ctx context.Context, convID string) (map[string][]*discovery.RouteEntry, error) {
	// For a private conversation, conv_id is typically "userA:userB" (sorted).
	// We look up routes for both users via the Discovery service.
	userIDs := parseConvUsers(convID)
	if len(userIDs) == 0 {
		return nil, nil
	}

	// Use BatchLookupRoute for efficiency
	resp, err := s.discoveryClient.BatchLookupRoute(ctx, &discovery.BatchLookupRouteRequest{
		UserIds: userIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("batch lookup route: %w", err)
	}

	result := make(map[string][]*discovery.RouteEntry, len(userIDs))
	for _, uid := range userIDs {
		if entryList, ok := resp.RouteMap[uid]; ok {
			result[uid] = entryList.Routes
		}
	}
	return result, nil
}

// pushNotifyToRoutes sends new_msg_notify to all relevant gateway instances via gRPC.
func (s *MessageService) pushNotifyToRoutes(
	ctx context.Context,
	routes map[string][]*discovery.RouteEntry,
	senderID string,
	convID string,
	seq int64,
	fromUserID string,
) {
	// Collect unique gateway addresses and the user IDs to notify at each gateway
	gatewayUsers := make(map[string][]string)
	for uid, devices := range routes {
		if uid == senderID {
			continue // skip sender's own devices (they already got the ack)
		}
		for _, d := range devices {
			gatewayUsers[d.GatewayAddr] = append(gatewayUsers[d.GatewayAddr], uid)
		}
	}

	for gwAddr, userIDs := range gatewayUsers {
		go func(addr string, uids []string) {
			notifyCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := s.notifyClient.PushNotification(notifyCtx, &gateway.PushNotificationRequest{
				UserIds: uids,
				Type:    "new_msg_notify",
				Data: map[string]string{
					"conv_id":   convID,
					"seq":       fmt.Sprintf("%d", seq),
					"sender_id": fromUserID,
				},
			})
			if err != nil {
				log.Printf("push notify to gateway %s: %v", addr, err)
			}
		}(gwAddr, userIDs)
	}
}

// parseConvUsers extracts user IDs from a private conversation ID.
// Convention: conv_id = "userA:userB" (lexicographically sorted).
func parseConvUsers(convID string) []string {
	for i := 0; i < len(convID); i++ {
		if convID[i] == ':' {
			return []string{convID[:i], convID[i+1:]}
		}
	}
	return nil
}
