package delivery

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/streampulse/streampulse/internal/ingestion/repository"
	"go.uber.org/zap"
)

type heartbeatRequest struct {
	StreamID string `json:"stream_id" binding:"required"`
	ViewerID string `json:"viewer_id" binding:"required"`
}

type Handler struct {
	producer *repository.HeartbeatProducer
	log      *zap.Logger
}

func NewHandler(producer *repository.HeartbeatProducer, log *zap.Logger) *Handler {
	return &Handler{
		producer: producer,
		log:      log,
	}
}

func (h *Handler) Register(r *gin.Engine) {
	r.GET("/health", h.health)
	r.POST("/api/v1/heartbeat", h.heartbeat)
}

func (h *Handler) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (h *Handler) heartbeat(c *gin.Context) {
	var req heartbeatRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid payload"})
		return
	}

	if err := h.producer.Publish(c.Request.Context(), req.StreamID, req.ViewerID); err != nil {
		h.log.Error("publish heartbeat", zap.Error(err))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "unavailable"})
		return
	}

	c.Status(http.StatusAccepted)
}
