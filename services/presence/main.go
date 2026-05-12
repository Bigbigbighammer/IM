package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"github.com/aaron/im/pkg/config"
	"github.com/aaron/im/pkg/grpcclient"
	redisRepo "github.com/aaron/im/pkg/repository/redis"
	"github.com/aaron/im/proto/discovery"
	"github.com/aaron/im/proto/presence"
)

func main() {
	cfgPath := "config.json"
	if len(os.Args) > 1 {
		cfgPath = os.Args[1]
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	// Initialize Redis client
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("connect redis: %v", err)
	}
	log.Println("Connected to Redis")

	// Initialize Kafka producer
	kafkaConfig := sarama.NewConfig()
	kafkaConfig.Producer.Return.Successes = true
	prod, err := sarama.NewSyncProducer(cfg.Kafka.Brokers, kafkaConfig)
	if err != nil {
		log.Fatalf("create kafka producer: %v", err)
	}
	defer prod.Close()
	log.Println("Connected to Kafka")

	// Establish gRPC client connection to Discovery service
	discoveryConn, err := grpcclient.DialNoBlock(cfg.Services.DiscoveryGrpcAddr)
	if err != nil {
		log.Fatalf("dial discovery service: %v", err)
	}
	defer discoveryConn.Close()
	discoveryClient := discovery.NewDiscoveryServiceClient(discoveryConn)

	// Create repository and service
	presenceRepo := redisRepo.NewPresenceRepository(rdb)
	svc := NewPresenceService(presenceRepo, prod, discoveryClient)

	// Start gRPC server
	grpcServer := grpc.NewServer()
	presence.RegisterPresenceServiceServer(grpcServer, svc)

	lis, err := net.Listen("tcp", cfg.Server.GrpcAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", cfg.Server.GrpcAddr, err)
	}

	go func() {
		log.Printf("Presence Service gRPC listening on %s", cfg.Server.GrpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down presence service...")
	grpcServer.GracefulStop()

	// Close Redis with timeout
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = rdb.Close()
	_ = shutdownCtx
}
