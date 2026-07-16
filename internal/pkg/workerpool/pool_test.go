package workerpool_test

import (
	"context"
	"testing"
	"time"

	"github.com/streampulse/streampulse/internal/pkg/workerpool"
)

func TestPool_BlocksWhenFull(t *testing.T) {
	pool := workerpool.New(1)
	defer pool.Close()

	gate := make(chan struct{})
	started := make(chan struct{})

	go func() {
		_ = pool.Submit(context.Background(), func(context.Context) error {
			close(started)
			<-gate
			return nil
		})
	}()

	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := pool.Submit(ctx, func(context.Context) error {
		return nil
	})
	if err == nil {
		t.Fatal("expected submit to fail when pool is full")
	}

	close(gate)
}

func TestPool_CloseWaitsForWorkers(t *testing.T) {
	pool := workerpool.New(2)

	done := make(chan struct{})
	if err := pool.Submit(context.Background(), func(context.Context) error {
		time.Sleep(50 * time.Millisecond)
		close(done)
		return nil
	}); err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	pool.Close()

	select {
	case <-done:
	default:
		t.Fatal("worker did not finish before Close returned")
	}
}

func TestPool_SubmitAfterClose(t *testing.T) {
	pool := workerpool.New(1)
	pool.Close()

	err := pool.Submit(context.Background(), func(context.Context) error {
		return nil
	})
	if err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
