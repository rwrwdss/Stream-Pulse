package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/streampulse/streampulse/internal/analytics/repository"
)

func TestViewerStore_CountActiveViewers(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	store := repository.NewViewerStore(client, 15*time.Second)

	ctx := context.Background()
	now := time.Now().UnixMilli()

	if err := store.RecordHeartbeat(ctx, "stream-1", "viewer-1", now); err != nil {
		t.Fatalf("record heartbeat: %v", err)
	}
	if err := store.RecordHeartbeat(ctx, "stream-1", "viewer-2", now); err != nil {
		t.Fatalf("record heartbeat: %v", err)
	}

	count, err := store.CountViewers(ctx, "stream-1")
	if err != nil {
		t.Fatalf("count viewers: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 viewers, got %d", count)
	}
}

func TestViewerStore_ExpiresInactiveViewers(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	store := repository.NewViewerStore(client, time.Second)

	ctx := context.Background()
	stale := time.Now().Add(-2 * time.Second).UnixMilli()

	if err := store.RecordHeartbeat(ctx, "stream-1", "viewer-1", stale); err != nil {
		t.Fatalf("record heartbeat: %v", err)
	}

	count, err := store.CountViewers(ctx, "stream-1")
	if err != nil {
		t.Fatalf("count viewers: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 viewers after ttl, got %d", count)
	}
}

func TestViewerStore_CountViewersBatch(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	store := repository.NewViewerStore(client, 15*time.Second)

	ctx := context.Background()
	now := time.Now().UnixMilli()

	_ = store.RecordHeartbeat(ctx, "stream-1", "viewer-1", now)
	_ = store.RecordHeartbeat(ctx, "stream-2", "viewer-2", now)
	_ = store.RecordHeartbeat(ctx, "stream-2", "viewer-3", now)

	counts, err := store.CountViewersBatch(ctx, []string{"stream-1", "stream-2"})
	if err != nil {
		t.Fatalf("batch count: %v", err)
	}
	if counts["stream-1"] != 1 || counts["stream-2"] != 2 {
		t.Fatalf("unexpected counts: %v", counts)
	}
}
