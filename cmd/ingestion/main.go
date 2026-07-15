package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/streampulse/streampulse/internal/ingestion/delivery"
	"github.com/streampulse/streampulse/internal/ingestion/repository"
	"github.com/streampulse/streampulse/internal/pkg/config"
	"github.com/streampulse/streampulse/internal/pkg/logger"
	"github.com/streampulse/streampulse/internal/pkg/shutdown"
	"go.uber.org/zap"
)

func main() {
	log, err := logger.New("ingestion")
	if err != nil {
		panic(err)
	}
	defer log.Sync()

	cfg := config.LoadServer("INGESTION", 8080)
	kafkaCfg := config.LoadKafka()

	producer := repository.NewHeartbeatProducer(kafkaCfg.Brokers, kafkaCfg.Topic)
	defer producer.Close()

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())

	handler := delivery.NewHandler(producer, log)
	handler.Register(router)

	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	srv := &http.Server{
		Addr:         addr,
		Handler:      router,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
	}

	ctx, cancel := shutdown.Context(context.Background())
	defer cancel()

	go func() {
		log.Info("ingestion started", zap.String("addr", addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("server failed", zap.Error(err))
		}
	}()

	<-ctx.Done()
	log.Info("shutting down ingestion")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("server shutdown", zap.Error(err))
	}

	log.Info("ingestion stopped")
}
