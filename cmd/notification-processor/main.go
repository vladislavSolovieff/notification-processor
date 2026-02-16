package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/joho/godotenv"

	"github.com/vladislavSolovieff/notification-processor/internal/config"
	"github.com/vladislavSolovieff/notification-processor/internal/kafka"
	"github.com/vladislavSolovieff/notification-processor/internal/processor"
	"github.com/vladislavSolovieff/notification-processor/internal/storage"
)

func main() {
	_ = godotenv.Load(".env")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config load: %v", err)
	}

	pool, err := storage.NewPostgres(ctx, cfg.DB)
	if err != nil {
		log.Fatalf("postgres connect: %v", err)
	}
	defer pool.Close()

	repo := storage.NewRepo(pool)
	handler := processor.NewHandler(repo)
	consumer := kafka.NewConsumer(cfg.Kafka, handler)

	log.Printf("started: postgres=%s@%s:%d/%s kafka=%s topic=%s group=%s",
		cfg.DB.User, cfg.DB.Host, cfg.DB.Port, cfg.DB.Name,
		cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID,
	)

	if err := consumer.Run(ctx); err != nil {
		log.Fatalf("consumer run: %v", err)
	}

	log.Printf("shutdown: consumer stopped")
}
