package main

import (
	"fmt"
	"math"
	"strconv"

	"github.com/tanish/cross-asset-monitor/internal/models"
	"gopkg.in/gomail.v2"
)

type emailConfig struct {
	host string
	port string
	user string
	pass string
}

func sendEmail(cfg emailConfig, recipients []string, e models.RegimeEvent) error {
	if len(recipients) == 0 {
		return nil
	}
	port, err := strconv.Atoi(cfg.port)
	if err != nil {
		port = 587
	}

	direction := "unusually high"
	if e.ZScore < 0 {
		direction = "unusually low"
	}

	severity := "Anomalous"
	if math.Abs(e.ZScore) > 3.0 {
		severity = "Severe"
	}

	subject := fmt.Sprintf(
		"[CAM] %s Regime Alert: %s / %s (z=%.2f)",
		severity, e.SymbolA, e.SymbolB, e.ZScore,
	)
	body := fmt.Sprintf(`
<html>
<body style="font-family: sans-serif; max-width: 600px; margin: 0 auto; padding: 24px; color: #1f2937;">

  <div style="border-left: 4px solid %s; padding-left: 16px; margin-bottom: 24px;">
    <h2 style="margin: 0 0 4px 0;">Regime Alert: %s / %s</h2>
    <p style="margin: 0; color: #6b7280;">The %d-day rolling correlation is %s</p>
  </div>

  <table style="width: 100%%; border-collapse: collapse; margin-bottom: 24px;">
    <tr style="background: #f9fafb;">
      <td style="padding: 10px 16px; font-weight: 600;">Correlation</td>
      <td style="padding: 10px 16px; font-family: monospace;">%.3f</td>
    </tr>
    <tr>
      <td style="padding: 10px 16px; font-weight: 600;">Z-Score</td>
      <td style="padding: 10px 16px; font-family: monospace; color: %s;">%.2fσ</td>
    </tr>
    <tr style="background: #f9fafb;">
      <td style="padding: 10px 16px; font-weight: 600;">Window</td>
      <td style="padding: 10px 16px;">%d days</td>
    </tr>
    <tr>
      <td style="padding: 10px 16px; font-weight: 600;">Date</td>
      <td style="padding: 10px 16px;">%s</td>
    </tr>
  </table>

  <div style="background: #fefce8; border: 1px solid #fde68a; border-radius: 8px; padding: 16px; margin-bottom: 24px;">
    <p style="margin: 0; font-size: 14px;">
      This relationship is <strong>%.1f standard deviations</strong> from its historical norm.
      A Z-score beyond ±2σ occurs roughly 5%% of the time under normal conditions.
      %s
    </p>
  </div>

  <p style="font-size: 12px; color: #9ca3af;">
    You are receiving this because you subscribed to Cross-Asset Correlation Monitor alerts.
    This is not financial advice.
  </p>

</body>
</html>
`,
		alertColor(e.ZScore),
		e.SymbolA, e.SymbolB,
		e.WindowDays, direction,
		e.Correlation,
		zscoreColor(e.ZScore), e.ZScore,
		e.WindowDays,
		e.Time.Format("2006-01-02"),
		math.Abs(e.ZScore),
		severityNote(e.ZScore),
	)

	d := gomail.NewDialer(cfg.host, port, cfg.user, cfg.pass)

	for _, recipient := range recipients {
		m := gomail.NewMessage()
		m.SetHeader("From", fmt.Sprintf("CAM Alerts <%s>", cfg.user))
		m.SetHeader("To", recipient)
		m.SetHeader("Subject", subject)
		m.SetBody("text/html", body)

		if err := d.DialAndSend(m); err != nil {
			return fmt.Errorf("failed to send to %s: %w", recipient, err)
		}
	}
	return nil
}

func alertColor(z float64) string {
	if math.Abs(z) > 3 {
		return "#ef4444"
	}
	return "#f59e0b"
}

func zscoreColor(z float64) string {
	if math.Abs(z) > 3 {
		return "#ef4444"
	}
	if math.Abs(z) > 2 {
		return "#f59e0b"
	}
	return "#6b7280"
}

func severityNote(z float64) string {
	if math.Abs(z) > 3 {
		return "This is a <strong>severe anomaly</strong> — beyond 3σ. Historically these precede significant market moves."
	}
	return "Monitor this relationship closely over the coming sessions."
}
