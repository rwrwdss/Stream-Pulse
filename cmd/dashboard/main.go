package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/streampulse/streampulse/internal/dashboard/delivery"
	"github.com/streampulse/streampulse/internal/pkg/config"
	"github.com/streampulse/streampulse/internal/pkg/logger"
	"github.com/streampulse/streampulse/internal/pkg/shutdown"
	"go.uber.org/zap"
)

func main() {
	log, err := logger.New("dashboard")
	if err != nil {
		panic(err)
	}
	defer log.Sync()

	cfg := config.LoadServer("DASHBOARD", 8081)
	dashboardCfg := config.LoadDashboard()

	handler, err := delivery.NewHandler(dashboardCfg.AnalyticsGRPCAddr, log)
	if err != nil {
		log.Fatal("analytics client", zap.Error(err))
	}

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	handler.Register(router)

	addr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	srv := &http.Server{
		Addr:         addr,
		Handler:      router,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: 0,
	}

	ctx, cancel := shutdown.Context(context.Background())
	defer cancel()

	go func() {
		log.Info("dashboard started", zap.String("addr", addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("server failed", zap.Error(err))
		}
	}()

	<-ctx.Done()
	log.Info("shutting down dashboard")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("server shutdown", zap.Error(err))
	}

	log.Info("dashboard stopped")
}
