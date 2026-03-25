package producer

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func newTestAPIServer() *APIServer {
	gen := NewEventGenerator()
	reg := prometheus.NewRegistry()
	metrics := NewProducerMetrics(reg)
	return NewAPIServer(8080, gen, metrics, reg)
}

func TestHealthEndpoint(t *testing.T) {
	s := newTestAPIServer()
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	s.server.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var resp map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if resp["status"] != "ok" {
		t.Errorf("expected status=ok, got %q", resp["status"])
	}
}

func TestRateEndpointValid(t *testing.T) {
	s := newTestAPIServer()
	req := httptest.NewRequest(http.MethodPost, "/rate", bytes.NewBufferString(`{"events_per_second":10.0}`))
	w := httptest.NewRecorder()
	s.server.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if s.generator.(*EventGenerator).GetRate() != 10.0 {
		t.Errorf("expected rate=10.0")
	}
}

func TestRateEndpointInvalid(t *testing.T) {
	cases := []string{`{"events_per_second":0}`, `{"events_per_second":-5}`, `{"events_per_second":1001}`}
	for _, body := range cases {
		s := newTestAPIServer()
		req := httptest.NewRequest(http.MethodPost, "/rate", bytes.NewBufferString(body))
		w := httptest.NewRecorder()
		s.server.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("body=%s: expected 400, got %d", body, w.Code)
		}
	}
}

func TestModeEndpoint(t *testing.T) {
	cases := map[string]GenerationMode{
		"regular": ModeRegular,
		"peak":    ModePeak,
		"night":   ModeNight,
	}
	for mode, expected := range cases {
		s := newTestAPIServer()
		req := httptest.NewRequest(http.MethodPost, "/mode", bytes.NewBufferString(`{"mode":"`+mode+`"}`))
		w := httptest.NewRecorder()
		s.server.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("mode=%s: expected 200, got %d", mode, w.Code)
		}
		if s.generator.(*EventGenerator).GetMode() != expected {
			t.Errorf("mode=%s: wrong mode set", mode)
		}
	}
}

func TestModeEndpointInvalid(t *testing.T) {
	s := newTestAPIServer()
	req := httptest.NewRequest(http.MethodPost, "/mode", bytes.NewBufferString(`{"mode":"turbo"}`))
	w := httptest.NewRecorder()
	s.server.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}
