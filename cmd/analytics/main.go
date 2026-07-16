package main

import (
	"context"
	"fmt"
	"net"
	"time"

	streampulsev1 "github.com/streampulse/streampulse/api/gen/streampulse/v1"
	"github.com/streampulse/streampulse/internal/analytics/delivery"
	"github.com/streampulse/streampulse/internal/analytics/repository"
	"github.com/streampulse/streampulse/internal/analytics/usecase"
	"github.com/streampulse/streampulse/internal/pkg/config"
	"github.com/streampulse/streampulse/internal/pkg/logger"
	"github.com/streampulse/streampulse/internal/pkg/retry"
	"github.com/streampulse/streampulse/internal/pkg/shutdown"
	"github.com/streampulse/streampulse/internal/pkg/workerpool"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

func main() {
	log, err := logger.New("analytics")
	if err != nil {
		panic(err)
	}
	defer log.Sync()

	serverCfg := config.LoadServer("ANALYTICS", 9090)
	kafkaCfg := config.LoadKafka()
	redisCfg := config.LoadRedis()
	pgCfg := config.LoadPostgres()
	poolCfg := config.LoadWorkerPool()
	analyticsCfg := config.LoadAnalytics()

	ctx, cancel := shutdown.Context(context.Background())
	defer cancel()

	startupCtx, startupCancel := context.WithTimeout(ctx, 2*time.Minute)
	defer startupCancel()

	pgConfig, err := pgxpool.ParseConfig(pgCfg.DSN)
	if err != nil {
		log.Fatal("postgres parse config", zap.Error(err))
	}
	pgConfig.MaxConns = pgCfg.MaxConns
	pgConfig.MinConns = pgCfg.MinConns
	pgConfig.MaxConnLifetime = pgCfg.MaxConnLifetime
	pgConfig.MaxConnIdleTime = pgCfg.MaxConnIdleTime

	var pgPool *pgxpool.Pool
	if err := retry.Do(startupCtx, 30, 2*time.Second, func() error {
		pool, err := pgxpool.NewWithConfig(startupCtx, pgConfig)
		if err != nil {
			return err
		}
		if err := pool.Ping(startupCtx); err != nil {
			pool.Close()
			return err
		}
		pgPool = pool
		return nil
	}); err != nil {
		log.Fatal("postgres connect", zap.Error(err))
	}
	defer pgPool.Close()

	redisClient := redis.NewClient(&redis.Options{
		Addr:         redisCfg.Addr,
		Password:     redisCfg.Password,
		DB:           redisCfg.DB,
		PoolSize:     redisCfg.PoolSize,
		MinIdleConns: redisCfg.MinIdleConns,
		PoolTimeout:  redisCfg.PoolTimeout,
	})
	defer redisClient.Close()

	if err := retry.Do(startupCtx, 30, 2*time.Second, func() error {
		return redisClient.Ping(startupCtx).Err()
	}); err != nil {
		log.Fatal("redis ping", zap.Error(err))
	}

	eventStore := repository.NewEventStore(pgPool)
	if err := eventStore.Migrate(ctx); err != nil {
		log.Fatal("postgres migrate", zap.Error(err))
	}

	consumer := repository.NewHeartbeatConsumer(kafkaCfg.Brokers, kafkaCfg.Topic, kafkaCfg.ConsumerGroup)
	defer consumer.Close()

	viewerStore := repository.NewViewerStore(redisClient, analyticsCfg.ViewerTTL)
	workerPool := workerpool.New(poolCfg.Size)
	processor := usecase.NewProcessor(
		consumer,
		viewerStore,
		eventStore,
		workerPool,
		kafkaCfg.BatchSize,
		kafkaCfg.BatchTimeout,
		log,
	)

	go func() {
		if err := processor.Run(ctx); err != nil && ctx.Err() == nil {
			log.Error("processor stopped", zap.Error(err))
		}
	}()

	grpcServer := grpc.NewServer()
	streampulsev1.RegisterAnalyticsServiceServer(grpcServer, delivery.NewAnalyticsServer(processor))

	addr := fmt.Sprintf("%s:%d", serverCfg.Host, serverCfg.Port)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal("listen", zap.Error(err))
	}

	go func() {
		log.Info("analytics started", zap.String("addr", addr))
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatal("grpc serve", zap.Error(err))
		}
	}()

	<-ctx.Done()
	log.Info("shutting down analytics")

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(15 * time.Second):
		grpcServer.Stop()
	}

	log.Info("analytics stopped")
}
