package main

import (
	"context"
	"database/sql"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/IBM/sarama"
	"google.golang.org/grpc"

	"github.com/aaron/im/pkg/config"
	"github.com/aaron/im/pkg/grpcclient"
	"github.com/aaron/im/pkg/idgen"
	mysqlRepo "github.com/aaron/im/pkg/repository/mysql"

	discovery "github.com/aaron/im/proto/discovery"
	gateway "github.com/aaron/im/proto/gateway"
	group "github.com/aaron/im/proto/group"
	presence "github.com/aaron/im/proto/presence"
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

	// ---------- MySQL ----------
	db, err := sql.Open("mysql", cfg.MySQL.DSN)
	if err != nil {
		log.Fatalf("open mysql: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(cfg.MySQL.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MySQL.MaxIdleConns)
	db.SetConnMaxLifetime(time.Duration(cfg.MySQL.ConnMaxLifetime) * time.Second)
	if err := db.Ping(); err != nil {
		log.Fatalf("ping mysql: %v", err)
	}
	log.Println("MySQL connected")

	// ---------- Snowflake ID generator ----------
	sf, err := idgen.NewSnowflake(cfg.Server.MachineID)
	if err != nil {
		log.Fatalf("create snowflake: %v", err)
	}

	// ---------- gRPC client connections ----------
	presenceConn, err := grpcclient.DialNoBlock(cfg.Services.PresenceGrpcAddr)
	if err != nil {
		log.Fatalf("dial presence: %v", err)
	}
	defer presenceConn.Close()

	discoveryConn, err := grpcclient.DialNoBlock(cfg.Services.DiscoveryGrpcAddr)
	if err != nil {
		log.Fatalf("dial discovery: %v", err)
	}
	defer discoveryConn.Close()

	gatewayConn, err := grpcclient.DialNoBlock(cfg.Services.GatewayGrpcAddr)
	if err != nil {
		log.Fatalf("dial gateway: %v", err)
	}
	defer gatewayConn.Close()

	presenceClient := presence.NewPresenceServiceClient(presenceConn)
	discoveryClient := discovery.NewDiscoveryServiceClient(discoveryConn)
	notifyClient := gateway.NewNotifyServiceClient(gatewayConn)

	// ---------- Repositories ----------
	groupRepo := mysqlRepo.NewGroupRepository(db)

	// ---------- Service ----------
	svc := NewGroupService(groupRepo, sf, db)

	// ---------- Kafka Consumer Group for group diffusion ----------
	kafkaConsumer, err := newKafkaConsumerGroup(cfg.Kafka.Brokers)
	if err != nil {
		log.Fatalf("create kafka consumer: %v", err)
	}
	defer func() {
		if err := kafkaConsumer.Close(); err != nil {
			log.Printf("close kafka consumer: %v", err)
		}
	}()

	worker := NewGroupDiffusionWorker(
		groupRepo,
		kafkaConsumer,
		discoveryClient,
		presenceClient,
		notifyClient,
	)

	// Start the diffusion worker in background
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		if err := worker.Run(ctx); err != nil {
			log.Printf("group diffusion worker stopped: %v", err)
		}
	}()

	// ---------- gRPC Server ----------
	grpcAddr := cfg.Server.GrpcAddr
	if grpcAddr == "" {
		grpcAddr = ":50055"
	}

	grpcServer := grpc.NewServer()
	group.RegisterGroupServiceServer(grpcServer, svc)

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", grpcAddr, err)
	}

	go func() {
		log.Printf("Group Service gRPC listening on %s", grpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down group service...")
	cancel()           // stop the diffusion worker
	grpcServer.GracefulStop()
}

// ---------- helpers ----------

func newKafkaConsumerGroup(brokers []string) (sarama.ConsumerGroup, error) {
	kafkaCfg := sarama.NewConfig()
	kafkaCfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRange()}
	kafkaCfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	return sarama.NewConsumerGroup(brokers, "group-diffusion-worker", kafkaCfg)
}
