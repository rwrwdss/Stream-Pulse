package repository

import (
	"context"
	"fmt"
	"time"

	streampulsev1 "github.com/streampulse/streampulse/api/gen/streampulse/v1"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
)

type HeartbeatProducer struct {
	writer *kafka.Writer
	topic  string
}

func NewHeartbeatProducer(brokers []string, topic string) *HeartbeatProducer {
	return &HeartbeatProducer{
		topic: topic,
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.LeastBytes{},
			BatchTimeout: 10 * time.Millisecond,
			Async:        true,
			RequiredAcks: kafka.RequireOne,
		},
	}
}

func (p *HeartbeatProducer) Publish(ctx context.Context, streamID, viewerID string) error {
	event := &streampulsev1.HeartbeatEvent{
		StreamId:  streamID,
		ViewerId:  viewerID,
		Timestamp: time.Now().UnixMilli(),
	}

	payload, err := proto.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal heartbeat: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(streamID),
		Value: payload,
		Time:  time.Now(),
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("write kafka message: %w", err)
	}

	return nil
}

func (p *HeartbeatProducer) Close() error {
	return p.writer.Close()
}
