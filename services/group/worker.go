package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/IBM/sarama"

	"github.com/aaron/im/pkg/repository"

	discovery "github.com/aaron/im/proto/discovery"
	gateway "github.com/aaron/im/proto/gateway"
	presence "github.com/aaron/im/proto/presence"
)

// ---------- Kafka diffusion message (same schema as message service) ----------

type GroupDiffusionMsg struct {
	GroupID  string `json:"group_id"`
	ConvID   string `json:"conv_id"`
	MsgID    int64  `json:"msg_id"`
	Seq      int64  `json:"seq"`
	SenderID string `json:"sender_id"`
}

// ---------- worker ----------

type GroupDiffusionWorker struct {
	groupRepo       repository.GroupRepository
	kafkaConsumer   sarama.ConsumerGroup
	discoveryClient discovery.DiscoveryServiceClient
	presenceClient  presence.PresenceServiceClient
	notifyClient    gateway.NotifyServiceClient
}

func NewGroupDiffusionWorker(
	groupRepo repository.GroupRepository,
	kafkaConsumer sarama.ConsumerGroup,
	discoveryClient discovery.DiscoveryServiceClient,
	presenceClient presence.PresenceServiceClient,
	notifyClient gateway.NotifyServiceClient,
) *GroupDiffusionWorker {
	return &GroupDiffusionWorker{
		groupRepo:       groupRepo,
		kafkaConsumer:   kafkaConsumer,
		discoveryClient: discoveryClient,
		presenceClient:  presenceClient,
		notifyClient:    notifyClient,
	}
}

// Run starts the Kafka consumer group loop. Blocks until ctx is cancelled.
func (w *GroupDiffusionWorker) Run(ctx context.Context) error {
	topics := []string{"group-diffusion"}
	handler := &consumerGroupHandler{w: w}

	for {
		if err := w.kafkaConsumer.Consume(ctx, topics, handler); err != nil {
			log.Printf("group diffusion consumer error: %v", err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// ---------- sarama ConsumerGroupHandler ----------

type consumerGroupHandler struct {
	w *GroupDiffusionWorker
}

func (h *consumerGroupHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (h *consumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *consumerGroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		h.w.handleDiffusion(sess.Context(), msg.Value)
		sess.MarkMessage(msg, "")
	}
	return nil
}

// ---------- core diffusion logic ----------

func (w *GroupDiffusionWorker) handleDiffusion(ctx context.Context, payload []byte) {
	var diffMsg GroupDiffusionMsg
	if err := json.Unmarshal(payload, &diffMsg); err != nil {
		log.Printf("unmarshal diffusion msg: %v", err)
		return
	}

	// 1. Get group members from DB
	members, err := w.groupRepo.GetMembers(ctx, diffMsg.GroupID)
	if err != nil {
		log.Printf("get group members for %s: %v", diffMsg.GroupID, err)
		return
	}

	// Filter out the sender
	receiverIDs := make([]string, 0, len(members))
	for _, m := range members {
		if m.UserID != diffMsg.SenderID {
			receiverIDs = append(receiverIDs, m.UserID)
		}
	}
	if len(receiverIDs) == 0 {
		return
	}

	// 2. Batch get online members via gRPC
	onlineUserIDs, err := w.batchGetOnline(ctx, receiverIDs)
	if err != nil {
		log.Printf("batch get online: %v", err)
		return
	}

	if len(onlineUserIDs) == 0 {
		return
	}

	// 3. Batch lookup routes via gRPC
	routes, err := w.batchLookupRoutes(ctx, onlineUserIDs)
	if err != nil {
		log.Printf("batch lookup routes: %v", err)
		return
	}

	// 4. Push notifications via gRPC
	w.pushToGateway(ctx, routes, diffMsg)
}

// batchGetOnline calls the Presence service via gRPC to find which users are online.
func (w *GroupDiffusionWorker) batchGetOnline(ctx context.Context, userIDs []string) ([]string, error) {
	resp, err := w.presenceClient.BatchGetOnline(ctx, &presence.BatchGetOnlineRequest{
		UserIds: userIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("presence batch get online: %w", err)
	}

	// Collect online user IDs from the OnlineMap
	onlineUserIDs := make([]string, 0, len(userIDs))
	for _, uid := range userIDs {
		if resp.OnlineMap[uid] {
			onlineUserIDs = append(onlineUserIDs, uid)
		}
	}
	return onlineUserIDs, nil
}

// batchLookupRoutes calls the Discovery service via gRPC to find gateway routes for users.
func (w *GroupDiffusionWorker) batchLookupRoutes(ctx context.Context, userIDs []string) (map[string][]*discovery.RouteEntry, error) {
	resp, err := w.discoveryClient.BatchLookupRoute(ctx, &discovery.BatchLookupRouteRequest{
		UserIds: userIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("discovery batch lookup route: %w", err)
	}

	result := make(map[string][]*discovery.RouteEntry, len(userIDs))
	for uid, entryList := range resp.RouteMap {
		result[uid] = entryList.Routes
	}
	return result, nil
}

// pushToGateway sends new_msg_notify to all online members via the Gateway service.
func (w *GroupDiffusionWorker) pushToGateway(
	ctx context.Context,
	routes map[string][]*discovery.RouteEntry,
	diffMsg GroupDiffusionMsg,
) {
	// Group user IDs by gateway address for batched notification
	gatewayUsers := make(map[string][]string)
	for uid, devices := range routes {
		if uid == diffMsg.SenderID {
			continue // skip sender
		}
		for _, d := range devices {
			gatewayUsers[d.GatewayAddr] = append(gatewayUsers[d.GatewayAddr], uid)
		}
	}

	for gwAddr, userIDs := range gatewayUsers {
		go func(addr string, uids []string) {
			_, err := w.notifyClient.PushNotification(ctx, &gateway.PushNotificationRequest{
				UserIds: uids,
				Type:    "new_msg_notify",
				Data: map[string]string{
					"conv_id":   diffMsg.ConvID,
					"seq":       fmt.Sprintf("%d", diffMsg.Seq),
					"sender_id": diffMsg.SenderID,
				},
			})
			if err != nil {
				log.Printf("push notify to gateway %s: %v", addr, err)
			}
		}(gwAddr, userIDs)
	}
}