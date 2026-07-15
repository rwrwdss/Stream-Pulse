package config

import (
	"os"
	"strconv"
	"time"
)

type Server struct {
	Host         string
	Port         int
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

type Kafka struct {
	Brokers       []string
	Topic         string
	ConsumerGroup string
	BatchSize     int
	BatchTimeout  time.Duration
}

type Redis struct {
	Addr         string
	Password     string
	DB           int
	PoolSize     int
	MinIdleConns int
	PoolTimeout  time.Duration
}

type Postgres struct {
	DSN             string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	MaxConnIdleTime time.Duration
}

type WorkerPool struct {
	Size int
}

type Analytics struct {
	ViewerTTL time.Duration
}

type Dashboard struct {
	AnalyticsGRPCAddr string
}

func LoadDashboard() Dashboard {
	return Dashboard{
		AnalyticsGRPCAddr: getEnv("ANALYTICS_GRPC_ADDR", "localhost:9090"),
	}
}

func LoadServer(prefix string, defaultPort int) Server {
	return Server{
		Host:         getEnv(prefix+"_HOST", "0.0.0.0"),
		Port:         getEnvInt(prefix+"_PORT", defaultPort),
		ReadTimeout:  getEnvDuration(prefix+"_READ_TIMEOUT", 5*time.Second),
		WriteTimeout: getEnvDuration(prefix+"_WRITE_TIMEOUT", 5*time.Second),
	}
}

func LoadKafka() Kafka {
	return Kafka{
		Brokers:       getEnvSlice("KAFKA_BROKERS", []string{"localhost:9092"}),
		Topic:         getEnv("KAFKA_TOPIC", "viewer-heartbeats"),
		ConsumerGroup: getEnv("KAFKA_CONSUMER_GROUP", "analytics-group"),
		BatchSize:     getEnvInt("KAFKA_BATCH_SIZE", 5000),
		BatchTimeout:  getEnvDuration("KAFKA_BATCH_TIMEOUT", time.Second),
	}
}

func LoadRedis() Redis {
	return Redis{
		Addr:         getEnv("REDIS_ADDR", "localhost:6379"),
		Password:     getEnv("REDIS_PASSWORD", ""),
		DB:           getEnvInt("REDIS_DB", 0),
		PoolSize:     getEnvInt("REDIS_POOL_SIZE", 64),
		MinIdleConns: getEnvInt("REDIS_MIN_IDLE_CONNS", 16),
		PoolTimeout:  getEnvDuration("REDIS_POOL_TIMEOUT", 4*time.Second),
	}
}

func LoadPostgres() Postgres {
	return Postgres{
		DSN:             getEnv("POSTGRES_DSN", "postgres://streampulse:streampulse@localhost:5432/streampulse?sslmode=disable"),
		MaxConns:        int32(getEnvInt("POSTGRES_MAX_CONNS", 32)),
		MinConns:        int32(getEnvInt("POSTGRES_MIN_CONNS", 8)),
		MaxConnLifetime: getEnvDuration("POSTGRES_MAX_CONN_LIFETIME", time.Hour),
		MaxConnIdleTime: getEnvDuration("POSTGRES_MAX_CONN_IDLE_TIME", 30*time.Minute),
	}
}

func LoadWorkerPool() WorkerPool {
	return WorkerPool{
		Size: getEnvInt("WORKER_POOL_SIZE", 16),
	}
}

func LoadAnalytics() Analytics {
	return Analytics{
		ViewerTTL: getEnvDuration("VIEWER_TTL", 15*time.Second),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}

func getEnvSlice(key string, fallback []string) []string {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	var result []string
	start := 0
	for i := 0; i <= len(v); i++ {
		if i == len(v) || v[i] == ',' {
			part := v[start:i]
			if part != "" {
				result = append(result, part)
			}
			start = i + 1
		}
	}
	if len(result) == 0 {
		return fallback
	}
	return result
}
