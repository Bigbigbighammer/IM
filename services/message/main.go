package main

import (
	"database/sql"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	_ "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"github.com/aaron/im/pkg/config"
	"github.com/aaron/im/pkg/grpcclient"
	"github.com/aaron/im/pkg/idgen"
	mysqlRepo "github.com/aaron/im/pkg/repository/mysql"
	redisRepo "github.com/aaron/im/pkg/repository/redis"

	discovery "github.com/aaron/im/proto/discovery"
	gateway "github.com/aaron/im/proto/gateway"
	message "github.com/aaron/im/proto/message"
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

	// ---------- Redis ----------
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})
	defer rdb.Close()
	log.Println("Redis connected")

	// ---------- Kafka Producer ----------
	kafkaProd, err := newKafkaProducer(cfg.Kafka.Brokers)
	if err != nil {
		log.Fatalf("create kafka producer: %v", err)
	}
	defer func() {
		if err := kafkaProd.Close(); err != nil {
			log.Printf("close kafka producer: %v", err)
		}
	}()
	log.Println("Kafka producer ready")

	// ---------- Snowflake ID generator ----------
	sf, err := idgen.NewSnowflake(cfg.Server.MachineID)
	if err != nil {
		log.Fatalf("create snowflake: %v", err)
	}

	// ---------- gRPC client connections ----------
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

	discoveryClient := discovery.NewDiscoveryServiceClient(discoveryConn)
	notifyClient := gateway.NewNotifyServiceClient(gatewayConn)

	// ---------- Repositories ----------
	msgRepo := mysqlRepo.NewMessageRepository(db)
	seqRepo := redisRepo.NewSeqRepository(rdb)

	// ---------- Service ----------
	svc := NewMessageService(
		msgRepo,
		seqRepo,
		sf,
		kafkaProd,
		discoveryClient,
		notifyClient,
	)

	// ---------- gRPC Server ----------
	grpcAddr := cfg.Server.GrpcAddr
	if grpcAddr == "" {
		grpcAddr = ":50054"
	}

	grpcServer := grpc.NewServer()
	message.RegisterMessageServiceServer(grpcServer, svc)

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", grpcAddr, err)
	}

	go func() {
		log.Printf("Message Service gRPC listening on %s", grpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down message service...")
	grpcServer.GracefulStop()
}

// ---------- helpers ----------

func newKafkaProducer(brokers []string) (sarama.SyncProducer, error) {
	kafkaCfg := sarama.NewConfig()
	kafkaCfg.Producer.Return.Successes = true
	kafkaCfg.Producer.RequiredAcks = sarama.WaitForAll // at-least-once: wait for all ISR acks
	kafkaCfg.Producer.Retry.Max = 5
	kafkaCfg.Producer.Idempotent = true                // enable idempotent producer to avoid duplicates on retries
	kafkaCfg.Net.MaxOpenRequests = 1                   // required when idempotent is true
	return sarama.NewSyncProducer(brokers, kafkaCfg)
}
