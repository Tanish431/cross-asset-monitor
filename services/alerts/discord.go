package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"

	"github.com/tanish/cross-asset-monitor/internal/models"
)

type discordEmbed struct {
	Title       string         `json:"title"`
	Description string         `json:"description"`
	Color       int            `json:"color"`
	Fields      []discordField `json:"fields"`
	Footer      discordFooter  `json:"footer"`
}

type discordField struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Inline bool   `json:"inline"`
}

type discordFooter struct {
	Text string `json:"text"`
}

type discordPayload struct {
	Username string         `json:"username"`
	Embeds   []discordEmbed `json:"embeds"`
}

func sendDiscord(webhookURL string, e models.RegimeEvent) error {
	if webhookURL == "" {
		return nil
	}

	color := 0xF59E0B
	if math.Abs(e.ZScore) > 3.0 {
		color = 0xEF4444 // red — severe
	}

	direction := "unusually high"
	if e.ZScore < 0 {
		direction = "unusually low"
	}
	embed := discordEmbed{
		Title: fmt.Sprintf("REGIME ALERT: %s / %s", e.SymbolA, e.SymbolB),
		Description: fmt.Sprintf(
			"The **%dd rolling correlation** between **%s** and **%s** is %s.",
			e.WindowDays, e.SymbolA, e.SymbolB, direction,
		),
		Color: color,
		Fields: []discordField{
			{Name: "Correlation", Value: fmt.Sprintf("%.3f", e.Correlation), Inline: true},
			{Name: "Z-Score", Value: fmt.Sprintf("%.2fσ", e.ZScore), Inline: true},
			{Name: "Window", Value: fmt.Sprintf("%d days", e.WindowDays), Inline: true},
			{Name: "Date", Value: e.Time.Format("2006-01-02"), Inline: true},
			{
				Name: "What this means",
				Value: fmt.Sprintf(
					"This relationship is **%.1f standard deviations** from its historical norm. Historical analogues suggest a potential regime shift.",
					math.Abs(e.ZScore),
				),
				Inline: false,
			},
		},
		Footer: discordFooter{Text: "Cross-Asset Correlation Monitor"},
	}

	payload := discordPayload{
		Username: "CAM Alert",
		Embeds:   []discordEmbed{embed},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	resp, err := http.Post(webhookURL, "application/json", bytes.NewBuffer(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return fmt.Errorf("discord returned %d", resp.StatusCode)
	}
	return nil
}
