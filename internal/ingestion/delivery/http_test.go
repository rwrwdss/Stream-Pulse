package delivery_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/streampulse/streampulse/internal/ingestion/delivery"
	"go.uber.org/zap"
)

func TestHandler_Health(t *testing.T) {
	gin.SetMode(gin.TestMode)

	log := zap.NewNop()
	handler := delivery.NewHandler(nil, log)

	router := gin.New()
	handler.Register(router)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
}

func TestHandler_Heartbeat_InvalidPayload(t *testing.T) {
	gin.SetMode(gin.TestMode)

	log := zap.NewNop()
	handler := delivery.NewHandler(nil, log)

	router := gin.New()
	handler.Register(router)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/heartbeat", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status: got %d", rec.Code)
	}
}
