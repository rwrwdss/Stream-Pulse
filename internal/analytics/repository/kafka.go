package repository

import (
	"context"
	"io"
	"time"

	streampulsev1 "github.com/streampulse/streampulse/api/gen/streampulse/v1"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
)

type HeartbeatConsumer struct {
	reader *kafka.Reader
}

func NewHeartbeatConsumer(brokers []string, topic, group string) *HeartbeatConsumer {
	return &HeartbeatConsumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          topic,
			GroupID:        group,
			MinBytes:       1,
			MaxBytes:       10e6,
			CommitInterval: time.Second,
			StartOffset:    kafka.LastOffset,
		}),
	}
}

type HeartbeatMessage struct {
	Event *streampulsev1.HeartbeatEvent
	Raw   kafka.Message
}

func (c *HeartbeatConsumer) Fetch(ctx context.Context) (*HeartbeatMessage, error) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}

	var event streampulsev1.HeartbeatEvent
	if err := proto.Unmarshal(msg.Value, &event); err != nil {
		_ = c.reader.CommitMessages(ctx, msg)
		return nil, err
	}

	return &HeartbeatMessage{
		Event: &event,
		Raw:   msg,
	}, nil
}

func (c *HeartbeatConsumer) Commit(ctx context.Context, msg kafka.Message) error {
	return c.reader.CommitMessages(ctx, msg)
}

func (c *HeartbeatConsumer) Close() error {
	return c.reader.Close()
}

func (c *HeartbeatConsumer) Stats() kafka.ReaderStats {
	return c.reader.Stats()
}

var _ io.Closer = (*HeartbeatConsumer)(nil)
