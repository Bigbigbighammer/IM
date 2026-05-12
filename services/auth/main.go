package main

import (
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	_ "github.com/go-sql-driver/mysql"

	"github.com/aaron/im/pkg/config"
	"github.com/aaron/im/pkg/idgen"
	mysqlRepo "github.com/aaron/im/pkg/repository/mysql"
	"github.com/aaron/im/proto/auth"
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

	// Initialize MySQL
	db, err := initMySQL(cfg)
	if err != nil {
		log.Fatalf("connect mysql: %v", err)
	}
	defer db.Close()
	log.Println("Connected to MySQL")

	// Initialize Snowflake ID generator
	idGen, err := idgen.NewSnowflake(cfg.Server.MachineID)
	if err != nil {
		log.Fatalf("init snowflake: %v", err)
	}

	// Create repository and service
	userRepo := mysqlRepo.NewUserRepository(db)
	svc := NewAuthService(userRepo, idGen, "im-secret-key")

	// --- Start HTTP server (external REST API) ---
	mux := http.NewServeMux()
	mux.HandleFunc("/api/register", handleRegister(svc))
	mux.HandleFunc("/api/login", handleLogin(svc))
	mux.HandleFunc("/api/verify", handleVerify(svc))
	mux.HandleFunc("/api/user/", handleGetUser(svc))

	httpServer := &http.Server{
		Addr:    cfg.Server.Addr,
		Handler: mux,
	}

	go func() {
		log.Printf("Auth Service HTTP listening on %s", cfg.Server.Addr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http listen: %v", err)
		}
	}()

	// --- Start gRPC server (internal service calls) ---
	grpcServer := grpc.NewServer()
	auth.RegisterAuthServiceServer(grpcServer, svc)

	lis, err := net.Listen("tcp", cfg.Server.GrpcAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", cfg.Server.GrpcAddr, err)
	}

	go func() {
		log.Printf("Auth Service gRPC listening on %s", cfg.Server.GrpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	// --- Graceful shutdown ---
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down auth service...")

	// Shutdown HTTP server
	httpServer.Shutdown(nil)

	// Shutdown gRPC server
	grpcServer.GracefulStop()

	log.Println("Auth service stopped")
}
