package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"device-manager/handlers"
	redisclient "device-manager/redis"

	"github.com/gorilla/mux"
)

func main() {
	redisclient.GetClient()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handlers.StartSubscriber(ctx)

	r := mux.NewRouter()
	r.HandleFunc("/api/devices", handlers.RegisterDevice).Methods("POST")
	r.HandleFunc("/api/devices", handlers.ListDevices).Methods("GET")
	r.HandleFunc("/api/devices/{id}", handlers.GetDevice).Methods("GET")
	r.HandleFunc("/api/devices/{id}/status", handlers.UpdateDeviceStatus).Methods("PUT")
	r.HandleFunc("/api/devices/{id}/upgrade", handlers.PullUpgrade).Methods("GET")

	r.Use(loggingMiddleware)

	port := getEnv("DM_HTTP_PORT", "8081")
	srv := &http.Server{
		Addr:         ":" + port,
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Printf("Device-Manager listening on :%s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down Device-Manager...")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Fatalf("Forced shutdown: %v", err)
	}
	cancel()
	log.Println("Device-Manager stopped")
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %v", r.Method, r.URL.Path, time.Since(start))
	})
}
