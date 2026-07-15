package delivery

import (
	"context"
	"time"

	streampulsev1 "github.com/streampulse/streampulse/api/gen/streampulse/v1"
	"github.com/streampulse/streampulse/internal/analytics/usecase"
)

type AnalyticsServer struct {
	streampulsev1.UnimplementedAnalyticsServiceServer
	processor *usecase.Processor
}

func NewAnalyticsServer(processor *usecase.Processor) *AnalyticsServer {
	return &AnalyticsServer{processor: processor}
}

func (s *AnalyticsServer) GetViewerCount(ctx context.Context, req *streampulsev1.ViewerCountRequest) (*streampulsev1.ViewerCountResponse, error) {
	count, updatedAt, err := s.processor.GetCount(req.StreamId)
	if err != nil {
		return nil, err
	}

	return &streampulsev1.ViewerCountResponse{
		StreamId:  req.StreamId,
		Count:     count,
		UpdatedAt: updatedAt,
	}, nil
}

func (s *AnalyticsServer) StreamViewerCounts(req *streampulsev1.StreamViewerCountRequest, stream streampulsev1.AnalyticsService_StreamViewerCountsServer) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-ticker.C:
			snapshot := s.processor.Snapshot(req.StreamIds)
			for _, update := range snapshot {
				if err := stream.Send(update); err != nil {
					return err
				}
			}
		}
	}
}
