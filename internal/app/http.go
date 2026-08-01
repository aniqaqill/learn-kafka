package app

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/aniqaqil/learn-kafka/internal/domain"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func HTTPHandler(orders *Orders) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(orders.metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("POST /v1/orders", func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var command domain.CreateOrder
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&command); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON: " + err.Error()})
			return
		}
		ctx, cancel := contextWithPublishTimeout(r, 10*time.Second)
		defer cancel()
		accepted, err := orders.Create(ctx, command)
		if err != nil {
			if errors.Is(err, r.Context().Err()) {
				writeJSON(w, http.StatusRequestTimeout, map[string]string{"error": err.Error()})
				return
			}
			command.Normalize()
			if command.Validate() != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			slog.ErrorContext(r.Context(), "publish order event", "error", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "broker did not confirm the event"})
			return
		}
		writeJSON(w, http.StatusAccepted, accepted)
	})
	return mux
}

func contextWithPublishTimeout(r *http.Request, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), timeout)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
