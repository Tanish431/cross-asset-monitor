package config

import (
	"log"
	"os"

	"github.com/joho/godotenv"
)

type Config struct {
	DBURL             string
	RedisURL          string
	KafkaBroker       string
	DiscordWebhookURL string
	SMTPHost          string
	SMTPPort          string
	SMTPUser          string
	SMTPPass          string
	AlertEmails       string
}

func Load() *Config {
	if err := godotenv.Load(); err != nil {
		log.Println("no .env file found, reading from environment")
	}
	return &Config{
		DBURL:             os.Getenv("DB_URL"),
		RedisURL:          os.Getenv("REDIS_URL"),
		KafkaBroker:       os.Getenv("KAFKA_BROKER"),
		DiscordWebhookURL: os.Getenv("DISCORD_WEBHOOK_URL"),
		SMTPHost:          os.Getenv("SMTP_HOST"),
		SMTPPort:          os.Getenv("SMTP_PORT"),
		SMTPUser:          os.Getenv("SMTP_USER"),
		SMTPPass:          os.Getenv("SMTP_PASS"),
		AlertEmails:       os.Getenv("ALERT_EMAILS"),
	}
}
