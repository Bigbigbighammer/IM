package main

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Client struct {
	UserID        string
	DeviceID      string
	Conn          *websocket.Conn
	LastHeartbeat time.Time
	mu            sync.Mutex
}

type ConnectionManager struct {
	mu      sync.RWMutex
	clients map[string]map[string]*Client // userID -> deviceID -> Client
}

func NewConnectionManager() *ConnectionManager {
	return &ConnectionManager{
		clients: make(map[string]map[string]*Client),
	}
}

func (cm *ConnectionManager) Register(userID, deviceID string, conn *websocket.Conn) *Client {
	client := &Client{
		UserID:        userID,
		DeviceID:      deviceID,
		Conn:          conn,
		LastHeartbeat: time.Now(),
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.clients[userID] == nil {
		cm.clients[userID] = make(map[string]*Client)
	}
	cm.clients[userID][deviceID] = client

	log.Printf("Client registered: user=%s device=%s, total devices=%d",
		userID, deviceID, len(cm.clients[userID]))
	return client
}

func (cm *ConnectionManager) Unregister(userID, deviceID string) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if devices, ok := cm.clients[userID]; ok {
		delete(devices, deviceID)
		if len(devices) == 0 {
			delete(cm.clients, userID)
		}
	}

	log.Printf("Client unregistered: user=%s device=%s", userID, deviceID)
}

func (cm *ConnectionManager) SendToUser(userID string, msg interface{}) error {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	devices, ok := cm.clients[userID]
	if !ok {
		return nil
	}

	var data []byte
	switch v := msg.(type) {
	case []byte:
		data = v
	default:
		var err error
		data, err = json.Marshal(v)
		if err != nil {
			return err
		}
	}

	for _, client := range devices {
		client.mu.Lock()
		err := client.Conn.WriteMessage(websocket.TextMessage, data)
		client.mu.Unlock()
		if err != nil {
			log.Printf("send to user=%s device=%s error: %v", userID, client.DeviceID, err)
		}
	}
	return nil
}

func (cm *ConnectionManager) GetOnlineUsers() []string {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	users := make([]string, 0, len(cm.clients))
	for userID := range cm.clients {
		users = append(users, userID)
	}
	return users
}

func (cm *ConnectionManager) heartbeatChecker() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		cm.mu.Lock()
		now := time.Now()
		for userID, devices := range cm.clients {
			for deviceID, client := range devices {
				if now.Sub(client.LastHeartbeat) > 90*time.Second {
					log.Printf("Heartbeat timeout: user=%s device=%s", userID, deviceID)
					client.Conn.Close()
					delete(devices, deviceID)
				}
			}
			if len(devices) == 0 {
				delete(cm.clients, userID)
			}
		}
		cm.mu.Unlock()
	}
}

func (cm *ConnectionManager) CloseAll() {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	for _, devices := range cm.clients {
		for _, client := range devices {
			client.Conn.Close()
		}
	}
	cm.clients = make(map[string]map[string]*Client)
}
