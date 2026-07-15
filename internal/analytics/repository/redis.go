package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type ViewerStore struct {
	client *redis.Client
	ttl    time.Duration
}

func NewViewerStore(client *redis.Client, ttl time.Duration) *ViewerStore {
	return &ViewerStore{
		client: client,
		ttl:    ttl,
	}
}

func (s *ViewerStore) streamKey(streamID string) string {
	return fmt.Sprintf("stream:%s:viewers", streamID)
}

func (s *ViewerStore) RecordHeartbeat(ctx context.Context, streamID, viewerID string, ts int64) error {
	key := s.streamKey(streamID)
	pipe := s.client.Pipeline()
	pipe.ZAdd(ctx, key, redis.Z{
		Score:  float64(ts),
		Member: viewerID,
	})
	pipe.Expire(ctx, key, s.ttl*3)
	_, err := pipe.Exec(ctx)
	return err
}

func (s *ViewerStore) CountViewers(ctx context.Context, streamID string) (int64, error) {
	key := s.streamKey(streamID)
	cutoff := float64(time.Now().Add(-s.ttl).UnixMilli())

	pipe := s.client.Pipeline()
	pipe.ZRemRangeByScore(ctx, key, "0", fmt.Sprintf("%f", cutoff))
	countCmd := pipe.ZCard(ctx, key)
	_, err := pipe.Exec(ctx)
	if err != nil {
		return 0, err
	}

	return countCmd.Val(), nil
}

func (s *ViewerStore) CountViewersBatch(ctx context.Context, streamIDs []string) (map[string]int64, error) {
	result := make(map[string]int64, len(streamIDs))
	cutoff := float64(time.Now().Add(-s.ttl).UnixMilli())

	pipe := s.client.Pipeline()
	countCmds := make(map[string]*redis.IntCmd, len(streamIDs))

	for _, streamID := range streamIDs {
		key := s.streamKey(streamID)
		pipe.ZRemRangeByScore(ctx, key, "0", fmt.Sprintf("%f", cutoff))
		countCmds[streamID] = pipe.ZCard(ctx, key)
	}

	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	for streamID, cmd := range countCmds {
		result[streamID] = cmd.Val()
	}

	return result, nil
}
