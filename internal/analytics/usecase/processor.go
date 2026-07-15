package usecase

import (
	"context"
	"sync"
	"time"

	streampulsev1 "github.com/streampulse/streampulse/api/gen/streampulse/v1"
	"github.com/streampulse/streampulse/internal/analytics/repository"
	"github.com/streampulse/streampulse/internal/pkg/workerpool"
	"go.uber.org/zap"
)

type Processor struct {
	consumer   *repository.HeartbeatConsumer
	viewers    *repository.ViewerStore
	events     *repository.EventStore
	pool       *workerpool.Pool
	batchSize  int
	batchWait  time.Duration
	log        *zap.Logger
	counts     map[string]int64
	countsMu   sync.RWMutex
	lastUpdate map[string]int64
}

func NewProcessor(
	consumer *repository.HeartbeatConsumer,
	viewers *repository.ViewerStore,
	events *repository.EventStore,
	pool *workerpool.Pool,
	batchSize int,
	batchWait time.Duration,
	log *zap.Logger,
) *Processor {
	return &Processor{
		consumer:   consumer,
		viewers:    viewers,
		events:     events,
		pool:       pool,
		batchSize:  batchSize,
		batchWait:  batchWait,
		log:        log,
		counts:     make(map[string]int64),
		lastUpdate: make(map[string]int64),
	}
}

func (p *Processor) Run(ctx context.Context) error {
	buffer := make([]repository.EventRecord, 0, p.batchSize)
	ticker := time.NewTicker(p.batchWait)
	defer ticker.Stop()

	flush := func() {
		if len(buffer) == 0 {
			return
		}
		batch := append([]repository.EventRecord(nil), buffer...)
		buffer = buffer[:0]

		if err := p.pool.Submit(ctx, func(ctx context.Context) error {
			if err := p.events.InsertBatch(ctx, batch); err != nil {
				p.log.Error("insert batch", zap.Error(err), zap.Int("size", len(batch)))
			}
			return nil
		}); err != nil {
			p.log.Error("submit batch job", zap.Error(err))
		}
	}

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				flush()
			}
		}
	}()

	for {
		if ctx.Err() != nil {
			flush()
			p.pool.Close()
			return ctx.Err()
		}

		msg, err := p.consumer.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				flush()
				p.pool.Close()
				return ctx.Err()
			}
			continue
		}

		event := msg.Event

		if err := p.viewers.RecordHeartbeat(ctx, event.StreamId, event.ViewerId, event.Timestamp); err != nil {
			p.log.Error("record heartbeat", zap.Error(err))
			continue
		}

		if err := p.consumer.Commit(ctx, msg.Raw); err != nil {
			p.log.Error("commit message", zap.Error(err))
		}

		buffer = append(buffer, repository.EventRecord{
			StreamID:  event.StreamId,
			ViewerID:  event.ViewerId,
			Timestamp: event.Timestamp,
		})

		count, err := p.viewers.CountViewers(ctx, event.StreamId)
		if err != nil {
			p.log.Error("count viewers", zap.Error(err))
		} else {
			p.setCount(event.StreamId, count)
		}

		if len(buffer) >= p.batchSize {
			flush()
		}
	}
}

func (p *Processor) setCount(streamID string, count int64) {
	p.countsMu.Lock()
	defer p.countsMu.Unlock()
	p.counts[streamID] = count
	p.lastUpdate[streamID] = time.Now().UnixMilli()
}

func (p *Processor) GetCount(streamID string) (int64, int64, error) {
	count, err := p.viewers.CountViewers(context.Background(), streamID)
	if err != nil {
		return 0, 0, err
	}
	p.setCount(streamID, count)
	return count, time.Now().UnixMilli(), nil
}

func (p *Processor) Snapshot(streamIDs []string) map[string]*streampulsev1.StreamViewerCountUpdate {
	if len(streamIDs) == 0 {
		p.countsMu.RLock()
		defer p.countsMu.RUnlock()

		result := make(map[string]*streampulsev1.StreamViewerCountUpdate, len(p.counts))
		for streamID, count := range p.counts {
			result[streamID] = &streampulsev1.StreamViewerCountUpdate{
				StreamId:  streamID,
				Count:     count,
				UpdatedAt: p.lastUpdate[streamID],
			}
		}
		return result
	}

	counts, err := p.viewers.CountViewersBatch(context.Background(), streamIDs)
	if err != nil {
		p.log.Error("batch count viewers", zap.Error(err))
		return nil
	}

	now := time.Now().UnixMilli()
	result := make(map[string]*streampulsev1.StreamViewerCountUpdate, len(counts))
	for streamID, count := range counts {
		p.setCount(streamID, count)
		result[streamID] = &streampulsev1.StreamViewerCountUpdate{
			StreamId:  streamID,
			Count:     count,
			UpdatedAt: now,
		}
	}
	return result
}
