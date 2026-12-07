// Command rocketmq-dash is a self-contained RocketMQ operations dashboard.
// It serves a web UI plus a JSON/SSE API, talking the native RocketMQ
// Remoting protocol with nothing but the Go standard library.
package main

import (
	"context"
	"embed"
	"errors"
	"io/fs"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/kouleen/rocketmq-dash/internal/config"
	"github.com/kouleen/rocketmq-dash/internal/rocketmq"
	"github.com/kouleen/rocketmq-dash/internal/service"
)

// webAssets embeds the whole frontend so the binary is fully standalone.
//
//go:embed web
var webAssets embed.FS

func main() {
	cfg := config.Load()
	log.Printf("starting rocketmq-dash: mode=%s namesrv=%v listen=%s refresh=%s",
		cfg.Mode, cfg.NameServers, cfg.Listen, cfg.Refresh)

	rmqClient := rocketmq.NewClient(cfg.Timeout)
	admin := rocketmq.NewAdmin(rmqClient, cfg.NameServers)

	svc := buildService(cfg, admin)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	hub := service.NewHub(svc, cfg.Refresh, cfg.NameServers)
	go hub.Start(ctx)

	webFS, err := fs.Sub(webAssets, "web")
	if err != nil {
		log.Fatalf("locate embedded web assets: %v", err)
	}
	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           service.NewHandler(svc, hub, webFS),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("dashboard listening port on %s (data mode: %s)", cfg.Listen, svc.Mode())
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutdown signal received, draining connections...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown: %v", err)
	}
	if err := rmqClient.Close(); err != nil {
		log.Printf("close remoting client: %v", err)
	}
}

// buildService wires the real RocketMQ backend. There is no simulated
// fallback: when the NameServer is unreachable the live service returns
// collection errors and the UI shows an empty state with the error reason.
func buildService(cfg config.Config, admin *rocketmq.Admin) service.Service {
	log.Println("data backend: live RocketMQ cluster")
	return service.NewLiveService(admin, cfg.NameServers)
}
