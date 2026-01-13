package httpingest

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"

	"pulsestream/internal/event"
	"pulsestream/internal/metrics"
	"pulsestream/internal/pipeline"
	"pulsestream/internal/tracing"
)

type Server struct {
	httpServer *http.Server
	pipeline   *pipeline.Pipeline
}

func NewServer(addr string, pl *pipeline.Pipeline) *Server {
	mux := http.NewServeMux()
	s := &Server{
		pipeline: pl,
		httpServer: &http.Server{
			Addr:    addr,
			Handler: mux,
		},
	}

	mux.HandleFunc("/ingest", s.handleIngest)

	return s
}

func (s *Server) Start() {
	log.Printf("HTTP ingest server listening on %s\n", s.httpServer.Addr)
	if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("http server failed: %v", err)
	}
}

func (s *Server) Stop(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status := http.StatusAccepted

	defer func() {
		if err := recover(); err != nil {
			log.Printf("panic in handleIngest: %v", err)
			status = http.StatusInternalServerError
			s.sendError(w, status, "INTERNAL_ERROR", "internal server error")
		}

		duration := time.Since(start).Seconds()
		metrics.HTTPRequestDuration.WithLabelValues(r.Method, "/ingest").Observe(duration)
		metrics.HTTPRequestsTotal.WithLabelValues(r.Method, "/ingest", strconv.Itoa(status)).Inc()
	}()

	ctx := r.Context()

	if tracing.Tracer != nil {
		var span trace.Span
		ctx, span = tracing.StartSpan(ctx, "http.ingest")
		if span != nil {
			defer span.End()
		}
	}

	if r.Method != http.MethodPost {
		status = http.StatusMethodNotAllowed
		s.sendError(w, status, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 1024*1024)
	defer r.Body.Close()

	var reader io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		gr, err := gzip.NewReader(r.Body)
		if err != nil {
			status = http.StatusBadRequest
			s.sendError(w, status, "INVALID_GZIP", "invalid gzip body")
			return
		}
		defer gr.Close()
		reader = gr
	}

	var rawEvents []event.RawEvent
	dec := json.NewDecoder(reader)
	if err := dec.Decode(&rawEvents); err != nil {
		status = http.StatusBadRequest
		if err == io.EOF {
			s.sendError(w, status, "EMPTY_BODY", "request body is empty")
		} else {
			errStr := err.Error()
			if strings.Contains(errStr, "request body too large") || strings.Contains(errStr, "http: request body too large") {
				status = http.StatusRequestEntityTooLarge
				s.sendError(w, status, "REQUEST_TOO_LARGE", "request body exceeds 1MB limit")
			} else {
				s.sendError(w, status, "INVALID_JSON", "invalid json body")
			}
		}
		return
	}

	var dummy json.RawMessage
	if err := dec.Decode(&dummy); err == nil {
		status = http.StatusRequestEntityTooLarge
		s.sendError(w, status, "REQUEST_TOO_LARGE", "request body exceeds 1MB limit")
		return
	}

	if len(rawEvents) == 0 {
		status = http.StatusNoContent
		w.WriteHeader(status)
		return
	}

	if len(rawEvents) > 1000 {
		status = http.StatusBadRequest
		s.sendError(w, status, "BATCH_TOO_LARGE", "batch size too large (max 1000 events)")
		return
	}

	now := time.Now().UnixMilli()
	for i, re := range rawEvents {
		if re.MatchID == "" {
			status = http.StatusBadRequest
			s.sendError(w, status, "MISSING_MATCH_ID", fmt.Sprintf("event %d: missing match_id", i))
			return
		}
		if re.TimestampMs <= 0 {
			status = http.StatusBadRequest
			s.sendError(w, status, "INVALID_TIMESTAMP", fmt.Sprintf("event %d: invalid timestamp", i))
			return
		}
		if re.TimestampMs > now+60000 {
			status = http.StatusBadRequest
			s.sendError(w, status, "TIMESTAMP_TOO_FUTURE", fmt.Sprintf("event %d: timestamp too far in future", i))
			return
		}
		if re.TimestampMs < now-86400000*7 {
			status = http.StatusBadRequest
			s.sendError(w, status, "TIMESTAMP_TOO_OLD", fmt.Sprintf("event %d: timestamp too old", i))
			return
		}
	}

	sort.Slice(rawEvents, func(i, j int) bool {
		if rawEvents[i].MatchID != rawEvents[j].MatchID {
			return rawEvents[i].MatchID < rawEvents[j].MatchID
		}
		return rawEvents[i].TimestampMs < rawEvents[j].TimestampMs
	})

	metrics.IngestBatchSize.Observe(float64(len(rawEvents)))

	if err := s.pipeline.Ingest(rawEvents); err != nil {
		status = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", "1")
		s.sendError(w, status, "INGEST_FULL", err.Error())
		return
	}

	for _, re := range rawEvents {
		metrics.EventsIngested.WithLabelValues(re.MatchID).Inc()
	}

	w.WriteHeader(status)
}

type ErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

func (s *Server) sendError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(ErrorResponse{
		Error: message,
		Code:  code,
	})
}
