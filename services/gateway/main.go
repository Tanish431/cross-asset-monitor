package main

import (
	"log"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	_ "github.com/lib/pq"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
)

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)
	hub := newHub()

	go hub.run()
	go consumeRegimeEvents(cfg.KafkaBroker, hub)

	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(corsMiddleware)

	r.Get("/api/assets", handleAssets(database))
	r.Get("/api/correlations", handleCorrelationMatrix(database))
	r.Get("/api/correlations/{symbolA}/{symbolB}", handlePairHistory(database))
	r.Get("/api/regime-events", handleRegimeEvents(database))
	r.Get("/api/signals", handleSignals(database))
	r.Get("/api/risk-premia", handleRiskPremia(database))
	r.Get("/api/analogues", handleAnalogues(database))
	r.Post("/api/subscribe", handleSubscribe(database))
	r.Post("/api/unsubscribe", handleUnsubscribe(database))
	r.Get("/api/lead-lag/{symbolA}/{symbolB}", handleLeadLag(database))
	r.Get("/api/regime-clusters", handleRegimeClusters(database))
	r.Post("/api/portfolio-stress", handlePortfolioStress(database))
	r.Get("/api/factor-exposures", handleFactorExposures(database))
	r.Get("/api/change-points", handleChangePoints(database))
	r.Get("/api/systemic-risk", handleSystemicRisk(database))
	r.Get("/api/transition-matrix", handleTransitionMatrix(database))
	r.Get("/api/episodes", handleEpisodes(database))
	r.Get("/api/forward-returns", handleForwardReturns(database))
	r.Get("/api/what-happens-next", handleWhatHappensNext(database))
	r.Get("/api/pca", handlePCA(database))
	r.Get("/ws", handleWS(hub))

	log.Println("gateway listening on :8080")
	http.ListenAndServe(":8080", r)
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
