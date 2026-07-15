package delivery

import (
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	streampulsev1 "github.com/streampulse/streampulse/api/gen/streampulse/v1"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

type Handler struct {
	analytics streampulsev1.AnalyticsServiceClient
	log       *zap.Logger
}

func NewHandler(analyticsAddr string, log *zap.Logger) (*Handler, error) {
	conn, err := grpc.NewClient(analyticsAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}

	return &Handler{
		analytics: streampulsev1.NewAnalyticsServiceClient(conn),
		log:       log,
	}, nil
}

func (h *Handler) Register(r *gin.Engine) {
	r.GET("/health", h.health)
	r.GET("/ws/streams/:stream_id/viewers", h.streamViewers)
}

func (h *Handler) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (h *Handler) streamViewers(c *gin.Context) {
	streamID := c.Param("stream_id")
	if streamID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "stream_id required"})
		return
	}

	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		h.log.Error("websocket upgrade", zap.Error(err))
		return
	}
	defer conn.Close()

	ctx := c.Request.Context()
	stream, err := h.analytics.StreamViewerCounts(ctx, &streampulsev1.StreamViewerCountRequest{
		StreamIds: []string{streamID},
	})
	if err != nil {
		h.log.Error("stream viewer counts", zap.Error(err))
		return
	}

	var writeMu sync.Mutex
	for {
		update, err := stream.Recv()
		if err != nil {
			if ctx.Err() == nil {
				h.log.Error("recv viewer update", zap.Error(err))
			}
			return
		}

		writeMu.Lock()
		err = conn.WriteJSON(gin.H{
			"stream_id":  update.StreamId,
			"count":      update.Count,
			"updated_at": update.UpdatedAt,
		})
		writeMu.Unlock()
		if err != nil {
			return
		}
	}
}
