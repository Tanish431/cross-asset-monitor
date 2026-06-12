package main

import (
	"context"
	"log"
	"math"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/tanish/cross-asset-monitor/config"
	"github.com/tanish/cross-asset-monitor/internal/db"
	"github.com/tanish/cross-asset-monitor/internal/kafka"
	"github.com/tanish/cross-asset-monitor/internal/models"
)

func main() {
	cfg := config.Load()
	database := db.Connect(cfg.DBURL)

	consumer := kafka.NewConsumer(cfg.KafkaBroker, "regime-events", "alerts-group")
	defer consumer.Close()

	eCfg := emailConfig{
		host: cfg.SMTPHost,
		port: cfg.SMTPPort,
		user: cfg.SMTPUser,
		pass: cfg.SMTPPass,
	}

	log.Println("alert service listening on regime-events...")

	ctx := context.Background()

	type alertKey struct {
		symbolA    string
		symbolB    string
		windowDays int
	}
	lastAlerted := map[alertKey]time.Time{}

	for {
		var event models.RegimeEvent
		if _, err := consumer.Decode(ctx, &event); err != nil {
			log.Printf("decode error: %v", err)
			continue
		}

		if math.Abs(event.ZScore) < 2.0 {
			continue
		}

		key := alertKey{event.SymbolA, event.SymbolB, event.WindowDays}
		if last, ok := lastAlerted[key]; ok {
			if time.Since(last) < 24*time.Hour {
				log.Printf("suppressing duplicate alert for %s/%s", event.SymbolA, event.SymbolB)
				continue
			}
		}

		log.Printf("sending alerts: %s/%s z=%.2f", event.SymbolA, event.SymbolB, event.ZScore)

		// discord
		if err := sendDiscord(cfg.DiscordWebhookURL, event); err != nil {
			log.Printf("discord error: %v", err)
		} else {
			log.Println("discord alert sent")
		}

		// load all active subscribers from DB
		recipients := loadSubscribers(ctx, database)

		// also add any hardcoded from .env (catches the seed email)
		if cfg.AlertEmails != "" {
			for _, e := range strings.Split(cfg.AlertEmails, ",") {
				e = strings.TrimSpace(e)
				if e != "" {
					recipients = append(recipients, e)
				}
			}
		}
		recipients = unique(recipients)

		if err := sendEmail(eCfg, recipients, event); err != nil {
			log.Printf("email error: %v", err)
		} else {
			log.Printf("email sent to %d recipients", len(recipients))
		}

		lastAlerted[key] = time.Now()
	}
}

func loadSubscribers(ctx context.Context, db_ *sqlx.DB) []string {
	var emails []string
	if err := db_.SelectContext(ctx, &emails,
		`SELECT email FROM alert_subscribers WHERE active = true`,
	); err != nil {
		log.Printf("error loading subscribers: %v", err)
	}
	return emails
}

func unique(s []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, v := range s {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}
