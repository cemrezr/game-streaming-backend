package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"pulsestream/internal/config"
	"pulsestream/internal/grpcserver"
	"pulsestream/internal/httpingest"
	"pulsestream/internal/pipeline"
	"pulsestream/internal/pubsub"
	"pulsestream/internal/storage"
	"pulsestream/internal/tracing"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	if jaegerEndpoint := os.Getenv("JAEGER_ENDPOINT"); jaegerEndpoint != "" {
		if err := tracing.InitTracing("pulsestream", jaegerEndpoint); err != nil {
			log.Printf("warning: failed to initialize tracing: %v", err)
		} else {
			log.Println("tracing initialized")
		}
	}

	httpAddr := ":" + cfg.HTTPPort
	grpcAddr := ":" + cfg.GRPCPort

	workerBufferSize := 512
	if envVal := os.Getenv("WORKER_BUFFER_SIZE"); envVal != "" {
		if parsed, err := strconv.Atoi(envVal); err == nil && parsed > 0 {
			workerBufferSize = parsed
		}
	}

	pipelineCfg := pipeline.Config{
		IngestBufferSize: cfg.MaxQueueSize,
		WorkerBufferSize: workerBufferSize,
		WorkerTTL:        cfg.WorkerTTL,
	}

	hubCfg := pubsub.Config{
		SubscriberQueueSize: 256,
	}

	store := storage.NewInMemoryStore()
	hub := pubsub.NewHub(hubCfg)

	pipe := pipeline.NewPipeline(ctx, pipelineCfg, store, hub)

	httpSrv := httpingest.NewServer(httpAddr, pipe)

	grpcSrvCfg := grpcserver.Config{
		Addr: grpcAddr,
	}
	grpcSrv := grpcserver.NewServer(grpcSrvCfg, store, hub)

	go func() {
		log.Printf("starting HTTP ingest server on %s\n", httpAddr)
		httpSrv.Start()
	}()

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsServer := &http.Server{
		Addr:    ":9090",
		Handler: metricsMux,
	}
	go func() {
		log.Printf("starting Prometheus metrics server on :9090/metrics\n")
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server error: %v\n", err)
		}
	}()

	go func() {
		log.Printf("starting gRPC server on %s\n", grpcAddr)
		if err := grpcSrv.Start(); err != nil {
			log.Printf("gRPC server exited with error: %v\n", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigCh
	log.Printf("received signal: %s, shutting down...\n", sig.String())

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()

	grpcSrv.Stop()

	if err := httpSrv.Stop(shutdownCtx); err != nil {
		log.Printf("http server shutdown error: %v\n", err)
	}

	pipe.Stop(shutdownCtx)

	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("metrics server shutdown error: %v\n", err)
	}

	log.Println("shutdown complete")
}
