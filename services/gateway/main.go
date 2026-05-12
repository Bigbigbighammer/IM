package main

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aaron/im/pkg/config"
	"github.com/aaron/im/pkg/protocol"
	gatewayPb "github.com/aaron/im/proto/gateway"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

type Server struct {
	cfg    *config.Config
	conns  *ConnectionManager
	client *ServiceClients
}

func main() {
	cfgPath := "config.json"
	if len(os.Args) > 1 {
		cfgPath = os.Args[1]
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	client, err := NewServiceClients(
		cfg.Services.AuthGrpcAddr,
		cfg.Services.MessageGrpcAddr,
		cfg.Services.PresenceGrpcAddr,
		cfg.Services.DiscoveryGrpcAddr,
	)
	if err != nil {
		log.Fatalf("create service clients: %v", err)
	}

	s := &Server{
		cfg:    cfg,
		conns:  NewConnectionManager(),
		client: client,
	}

	// WebSocket + HTTP server
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.handleWebSocket)

	httpServer := &http.Server{
		Addr:    cfg.Server.Addr,
		Handler: mux,
	}

	// gRPC server for receiving push notifications
	notifyServer := NewNotifyServer(s.conns)
	grpcServer := grpc.NewServer()
	gatewayPb.RegisterNotifyServiceServer(grpcServer, notifyServer)

	grpcAddr := cfg.Server.GrpcAddr
	if grpcAddr == "" {
		grpcAddr = ":50060"
	}
	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen grpc: %v", err)
	}

	go func() {
		log.Printf("Gateway gRPC listening on %s", grpcAddr)
		if err := grpcServer.Serve(grpcLis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	go func() {
		log.Printf("Gateway HTTP listening on %s", cfg.Server.Addr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	go s.conns.heartbeatChecker()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down gateway...")
	grpcServer.GracefulStop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpServer.Shutdown(ctx)
	s.conns.CloseAll()
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	token := r.URL.Query().Get("token")
	if token == "" {
		http.Error(w, "missing token", http.StatusUnauthorized)
		return
	}

	userID, err := s.client.VerifyToken(r.Context(), token)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	deviceID := r.URL.Query().Get("device_id")
	if deviceID == "" {
		deviceID = "default"
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("upgrade error: %v", err)
		return
	}

	client := s.conns.Register(userID, deviceID, conn)

	// Register route and set online via gRPC
	gatewayAddr := s.cfg.Server.GrpcAddr
	if err := s.client.RegisterRoute(r.Context(), userID, deviceID, gatewayAddr); err != nil {
		log.Printf("register route error: %v", err)
	}
	if err := s.client.SetOnline(r.Context(), userID, deviceID, gatewayAddr); err != nil {
		log.Printf("set online error: %v", err)
	}

	go s.readPump(client)
}

func (s *Server) readPump(c *Client) {
	defer func() {
		s.client.SetOffline(context.Background(), c.UserID, c.DeviceID)
		s.client.DeregisterRoute(context.Background(), c.UserID, c.DeviceID)
		s.conns.Unregister(c.UserID, c.DeviceID)
		c.Conn.Close()
	}()

	c.Conn.SetReadDeadline(time.Now().Add(90 * time.Second))
	c.Conn.SetPongHandler(func(string) error {
		c.Conn.SetReadDeadline(time.Now().Add(90 * time.Second))
		c.LastHeartbeat = time.Now()
		return nil
	})

	for {
		_, message, err := c.Conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway) {
				log.Printf("read error: %v", err)
			}
			break
		}

		var msg protocol.WSMessage
		if err := json.Unmarshal(message, &msg); err != nil {
			log.Printf("unmarshal error: %v", err)
			continue
		}

		s.handleMessage(c, &msg)
	}
}

func (s *Server) handleMessage(c *Client, msg *protocol.WSMessage) {
	switch msg.Type {
	case protocol.TypeSendMsg:
		s.handleSendMsg(c, msg)
	case protocol.TypePullMsg:
		s.handlePullMsg(c, msg)
	case protocol.TypeSendGroupMsg:
		s.handleSendGroupMsg(c, msg)
	case protocol.TypeHeartbeat:
		s.handleHeartbeat(c, msg)
	default:
		log.Printf("unknown message type: %s", msg.Type)
	}
}

func (s *Server) handleSendMsg(c *Client, msg *protocol.WSMessage) {
	var data protocol.SendMsgData
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		log.Printf("parse send_msg data: %v", err)
		return
	}

	msgID, seq, err := s.client.SendMessage(context.Background(), data.ConvID, c.UserID, data.ClientID, data.MsgType, data.Content)
	if err != nil {
		log.Printf("send message error: %v", err)
		s.sendError(c, msg.Seq, 500, err.Error())
		return
	}

	ack := protocol.WSMessage{
		Type: protocol.TypeMsgAck,
		Seq:  msg.Seq,
		Data: mustMarshal(protocol.MsgAckData{
			MsgID:  msgID,
			Seq:    seq,
			ConvID: data.ConvID,
		}),
	}
	s.sendWS(c, &ack)
}

func (s *Server) handlePullMsg(c *Client, msg *protocol.WSMessage) {
	var data protocol.PullMsgData
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		log.Printf("parse pull_msg data: %v", err)
		return
	}

	messages, hasMore, err := s.client.PullMessage(context.Background(), data.ConvID, data.StartSeq, data.Limit)
	if err != nil {
		log.Printf("pull message error: %v", err)
		s.sendError(c, msg.Seq, 500, err.Error())
		return
	}

	msgDatas := make([]protocol.MsgData, len(messages))
	for i, m := range messages {
		msgDatas[i] = protocol.MsgData{
			MsgID:    m.MsgId,
			ConvID:   m.ConvId,
			Seq:      m.Seq,
			SenderID: m.SenderId,
			MsgType:  m.MsgType,
			Content:  m.Content,
			ClientID: m.ClientId,
		}
	}

	resp := protocol.WSMessage{
		Type: protocol.TypePullMsgResp,
		Seq:  msg.Seq,
		Data: mustMarshal(protocol.PullMsgRespData{
			Messages: msgDatas,
			HasMore:  hasMore,
		}),
	}
	s.sendWS(c, &resp)
}

func (s *Server) handleSendGroupMsg(c *Client, msg *protocol.WSMessage) {
	var data protocol.SendGroupMsgData
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		log.Printf("parse send_group_msg data: %v", err)
		return
	}

	convID := "conv_" + data.GroupID
	msgID, seq, err := s.client.SendGroupMessage(context.Background(), data.GroupID, convID, c.UserID, data.ClientID, data.MsgType, data.Content)
	if err != nil {
		log.Printf("send group message error: %v", err)
		s.sendError(c, msg.Seq, 500, err.Error())
		return
	}

	ack := protocol.WSMessage{
		Type: protocol.TypeMsgAck,
		Seq:  msg.Seq,
		Data: mustMarshal(protocol.MsgAckData{
			MsgID:  msgID,
			Seq:    seq,
			ConvID: convID,
		}),
	}
	s.sendWS(c, &ack)
}

func (s *Server) handleHeartbeat(c *Client, msg *protocol.WSMessage) {
	c.LastHeartbeat = time.Now()
	c.Conn.SetReadDeadline(time.Now().Add(90 * time.Second))
	resp := protocol.WSMessage{Type: protocol.TypeHeartbeatAck, Seq: msg.Seq}
	s.sendWS(c, &resp)
}

func (s *Server) sendWS(c *Client, msg *protocol.WSMessage) {
	data, err := json.Marshal(msg)
	if err != nil {
		log.Printf("marshal ws message: %v", err)
		return
	}
	c.mu.Lock()
	c.Conn.WriteMessage(websocket.TextMessage, data)
	c.mu.Unlock()
}

func (s *Server) sendError(c *Client, seq int64, code int32, message string) {
	resp := protocol.WSMessage{
		Type: protocol.TypeError,
		Seq:  seq,
		Data: mustMarshal(protocol.ErrorData{Code: code, Message: message}),
	}
	s.sendWS(c, &resp)
}