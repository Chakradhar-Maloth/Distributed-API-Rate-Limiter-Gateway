package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dinesh-reddys/distributed-api-rate-limiter-gateway/internal/audit"
	"github.com/dinesh-reddys/distributed-api-rate-limiter-gateway/internal/config"
	"github.com/dinesh-reddys/distributed-api-rate-limiter-gateway/internal/ratelimit"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	cfg, err := config.LoadLimiter()
	if err != nil {
		log.Fatalf("load rate limiter config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := ratelimit.NewRedisStore(ctx, cfg.RedisAddr)
	if err != nil {
		log.Fatalf("connect Redis: %v", err)
	}
	defer func() {
		_ = store.Close()
	}()

	recorder, err := audit.NewPostgresRecorder(ctx, cfg.PostgresDSN, cfg.AuditQueue)
	if err != nil {
		log.Fatalf("connect PostgreSQL audit store: %v", err)
	}
	defer recorder.Close()

	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	service := ratelimit.NewService(store, recorder, cfg.TenantPolicies, registry)

	grpcServer := grpc.NewServer()
	ratelimit.RegisterRateLimiterServer(grpcServer, service)
	reflection.Register(grpcServer)

	listener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		log.Fatalf("listen on %s: %v", cfg.GRPCAddr, err)
	}

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		pingCtx, cancel := context.WithTimeout(r.Context(), 150*time.Millisecond)
		defer cancel()
		if err := store.Ping(pingCtx); err != nil {
			http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	metricsServer := &http.Server{
		Addr:              cfg.MetricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 2 * time.Second,
	}

	go func() {
		log.Printf("rate limiter metrics listening on %s", cfg.MetricsAddr)
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("metrics server: %v", err)
		}
	}()

	go func() {
		log.Printf("rate limiter gRPC listening on %s", cfg.GRPCAddr)
		if err := grpcServer.Serve(listener); err != nil {
			log.Fatalf("grpc server: %v", err)
		}
	}()

	<-ctx.Done()
	grpcServer.GracefulStop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("metrics shutdown: %v", err)
	}
}
