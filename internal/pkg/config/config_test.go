package config_test

import (
	"testing"
	"time"

	"github.com/streampulse/streampulse/internal/pkg/config"
)

func TestLoadServer_UsesEnv(t *testing.T) {
	t.Setenv("INGESTION_HOST", "127.0.0.1")
	t.Setenv("INGESTION_PORT", "9099")
	t.Setenv("INGESTION_READ_TIMEOUT", "10s")

	cfg := config.LoadServer("INGESTION", 8080)

	if cfg.Host != "127.0.0.1" {
		t.Fatalf("host: got %q", cfg.Host)
	}
	if cfg.Port != 9099 {
		t.Fatalf("port: got %d", cfg.Port)
	}
	if cfg.ReadTimeout != 10*time.Second {
		t.Fatalf("read timeout: got %s", cfg.ReadTimeout)
	}
}

func TestLoadKafka_BrokersFromEnv(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "kafka1:9092,kafka2:9092")

	cfg := config.LoadKafka()

	if len(cfg.Brokers) != 2 {
		t.Fatalf("brokers len: got %d", len(cfg.Brokers))
	}
	if cfg.Brokers[0] != "kafka1:9092" || cfg.Brokers[1] != "kafka2:9092" {
		t.Fatalf("brokers: got %v", cfg.Brokers)
	}
}

func TestLoadAnalytics_DefaultViewerTTL(t *testing.T) {
	cfg := config.LoadAnalytics()
	if cfg.ViewerTTL != 15*time.Second {
		t.Fatalf("viewer ttl: got %s", cfg.ViewerTTL)
	}
}
