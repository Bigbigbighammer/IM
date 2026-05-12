package config

import (
	"encoding/json"
	"fmt"
	"os"
)

type Config struct {
	Server   ServerConfig   `json:"server"`
	MySQL    MySQLConfig    `json:"mysql"`
	Redis    RedisConfig    `json:"redis"`
	Kafka    KafkaConfig    `json:"kafka"`
	Services ServicesConfig `json:"services"`
}

type ServerConfig struct {
	Addr      string `json:"addr"`
	GrpcAddr  string `json:"grpc_addr"`
	ServiceID string `json:"service_id"`
	MachineID int64  `json:"machine_id"`
}

type MySQLConfig struct {
	DSN             string `json:"dsn"`
	MaxOpenConns    int    `json:"max_open_conns"`
	MaxIdleConns    int    `json:"max_idle_conns"`
	ConnMaxLifetime int    `json:"conn_max_lifetime_seconds"`
}

type RedisConfig struct {
	Addr     string `json:"addr"`
	Password string `json:"password"`
	DB       int    `json:"db"`
}

type KafkaConfig struct {
	Brokers []string `json:"brokers"`
}

type ServicesConfig struct {
	GatewayGrpcAddr   string `json:"gateway_grpc_addr"`
	MessageGrpcAddr   string `json:"message_grpc_addr"`
	GroupGrpcAddr     string `json:"group_grpc_addr"`
	PresenceGrpcAddr  string `json:"presence_grpc_addr"`
	PushGrpcAddr      string `json:"push_grpc_addr"`
	AuthGrpcAddr      string `json:"auth_grpc_addr"`
	DiscoveryGrpcAddr string `json:"discovery_grpc_addr"`

	// HTTP addresses (only for gateway WS and auth REST)
	GatewayHTTPAddr string `json:"gateway_addr"`
	AuthHTTPAddr    string `json:"auth_addr"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	return &cfg, nil
}
