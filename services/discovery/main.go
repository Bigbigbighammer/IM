package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"github.com/aaron/im/pkg/config"
	"github.com/aaron/im/pkg/grpcclient"
	"github.com/aaron/im/proto/discovery"
	"github.com/aaron/im/proto/gateway"
	redisrepo "github.com/aaron/im/pkg/repository/redis"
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

	// Initialise Redis client.
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rdb.Ping(ctx).Err(); err != nil {
		cancel()
		log.Fatalf("redis ping: %v", err)
	}
	cancel()

	// Build dependencies.
	routeRepo := redisrepo.NewRouteRepository(rdb)
	registry := NewServiceRegistry()

	// Establish gRPC client connection to Gateway.
	gatewayConn, err := grpcclient.DialNoBlock(cfg.Services.GatewayGrpcAddr)
	if err != nil {
		log.Fatalf("dial gateway: %v", err)
	}
	notifyClient := gateway.NewNotifyServiceClient(gatewayConn)

	svc := NewDiscoveryService(routeRepo, registry, notifyClient)

	// Start gRPC server.
	grpcAddr := cfg.Server.GrpcAddr
	if grpcAddr == "" {
		grpcAddr = ":9090"
	}

	grpcServer := grpc.NewServer()
	discovery.RegisterDiscoveryServiceServer(grpcServer, svc)

	listener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", grpcAddr, err)
	}

	go func() {
		log.Printf("Discovery Service gRPC listening on %s", grpcAddr)
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	// Graceful shutdown.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down discovery service...")
	grpcServer.GracefulStop()
	_ = gatewayConn.Close()
	_ = rdb.Close()
}
