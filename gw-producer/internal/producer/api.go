package producer

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	_ "gw-producer/docs/producer"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	httpSwagger "github.com/swaggo/http-swagger"
)

// APIServer is an HTTP server exposing health, metrics, and control endpoints.
type APIServer struct {
	generator Generator
	metrics   *ProducerMetrics
	server    *http.Server
}

func NewAPIServer(port int, generator Generator, metrics *ProducerMetrics, reg prometheus.Gatherer) *APIServer {
	s := &APIServer{generator: generator, metrics: metrics}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("POST /rate", s.handleRate)
	mux.HandleFunc("POST /mode", s.handleMode)
	mux.Handle("/swagger/", httpSwagger.WrapHandler)

	s.server = &http.Server{Addr: fmt.Sprintf(":%d", port), Handler: mux}
	return s
}

func (s *APIServer) Start() error                       { return s.server.ListenAndServe() }
func (s *APIServer) Shutdown(ctx context.Context) error { return s.server.Shutdown(ctx) }

// handleHealth godoc
// @Summary     Health check
// @Tags        system
// @Produce     json
// @Success     200 {object} map[string]string
// @Router      /health [get]
func (s *APIServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"ok"}`))
}

type rateRequest struct {
	EventsPerSecond float64 `json:"events_per_second" example:"5.0"`
}

// handleRate godoc
// @Summary     Set generation rate
// @Tags        control
// @Accept      json
// @Produce     json
// @Param       body body rateRequest true "Rate config"
// @Success     200 {object} map[string]string
// @Failure     400 {object} map[string]string
// @Router      /rate [post]
func (s *APIServer) handleRate(w http.ResponseWriter, r *http.Request) {
	var req rateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if req.EventsPerSecond <= 0 || req.EventsPerSecond > 1000 {
		writeError(w, http.StatusBadRequest, "events_per_second must be > 0 and <= 1000")
		return
	}
	s.generator.SetRate(req.EventsPerSecond)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"ok"}`))
}

type modeRequest struct {
	Mode string `json:"mode" example:"regular" enums:"regular,peak,night"`
}

// handleMode godoc
// @Summary     Set generation mode
// @Tags        control
// @Accept      json
// @Produce     json
// @Param       body body modeRequest true "Mode config"
// @Success     200 {object} map[string]string
// @Failure     400 {object} map[string]string
// @Router      /mode [post]
func (s *APIServer) handleMode(w http.ResponseWriter, r *http.Request) {
	var req modeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	var mode GenerationMode
	switch req.Mode {
	case "regular":
		mode = ModeRegular
	case "peak":
		mode = ModePeak
	case "night":
		mode = ModeNight
	default:
		writeError(w, http.StatusBadRequest, `mode must be one of: "regular", "peak", "night"`)
		return
	}
	s.generator.SetMode(mode)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"ok"}`))
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	resp, _ := json.Marshal(map[string]string{"error": msg})
	w.Write(resp)
}
