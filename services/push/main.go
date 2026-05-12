package main

import (
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/aaron/im/pkg/config"
	"github.com/aaron/im/proto/push"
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

	svc := NewPushService()

	// Start gRPC server
	grpcServer := grpc.NewServer()
	push.RegisterPushServiceServer(grpcServer, svc)

	lis, err := net.Listen("tcp", cfg.Server.GrpcAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", cfg.Server.GrpcAddr, err)
	}

	go func() {
		log.Printf("Push Service gRPC listening on %s", cfg.Server.GrpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down push service...")
	grpcServer.GracefulStop()
}
