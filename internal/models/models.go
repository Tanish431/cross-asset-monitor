package models

import "time"

type Asset struct {
	ID         int    `db:"id"`
	Symbol     string `db:"symbol"`
	Name       string `db:"name"`
	AssetClass string `db:"asset_class"`
	Source     string `db:"source"`
}

type Price struct {
	Time    time.Time `db:"time"`
	AssetID int       `db:"asset_id"`
	Open    float64   `db:"open"`
	High    float64   `db:"high"`
	Low     float64   `db:"low"`
	Close   float64   `db:"close"`
	Volume  float64   `db:"volume"`
}

type Return struct {
	Time      time.Time `db:"time"`
	AssetID   int       `db:"asset_id"`
	LogReturn float64   `db:"log_return"`
}

type PriceMessage struct {
	Symbol string    `json:"symbol"`
	Time   time.Time `json:"time"`
	Close  float64   `json:"close"`
}

type Correlation struct {
	Time        time.Time `db:"time"`
	AssetAID    int       `db:"asset_a_id"`
	AssetBID    int       `db:"asset_b_id"`
	WindowDays  int       `db:"window_days"`
	Correlation float64   `db:"correlation"`
	ZScore      float64   `db:"zscore"`
}

type RegimeEvent struct {
	Time        time.Time `json:"time"`
	SymbolA     string    `json:"symbol_a"`
	SymbolB     string    `json:"symbol_b"`
	WindowDays  int       `json:"window_days"`
	Correlation float64   `json:"correlation"`
	ZScore      float64   `json:"zscore"`
}

type Signal struct {
	Time       time.Time `db:"time"`
	AssetID    int       `db:"asset_id"`
	SignalType string    `db:"signal_type"`
	Value      float64   `db:"value"`
	Normalized float64   `db:"normalized"`
}

type RiskPremia struct {
	Time     time.Time `db:"time"`
	AssetID  int       `db:"asset_id"`
	Factor   string    `db:"factor"`
	RawScore float64   `db:"raw_score"`
	ZScore   float64   `db:"zscore"`
	Rank     int       `db:"rank"`
}

type ForwardReturn struct {
	TriggeredAsset int     `db:"triggered_asset"`
	HorizonDays    int     `db:"horizon_days"`
	WindowDays     int     `db:"window_days"`
	AvgReturn      float64 `db:"avg_return"`
	MedianReturn   float64 `db:"median_return"`
	WinRate        float64 `db:"win_rate"`
	SampleCount    int     `db:"sample_count"`
}

type LeadLag struct {
	Time        time.Time `db:"time"`
	AssetAID    int       `db:"asset_a_id"`
	AssetBID    int       `db:"asset_b_id"`
	LagDays     int       `db:"lag_days"`
	Correlation float64   `db:"correlation"`
}

type RegimeCluster struct {
	Time       time.Time `db:"time"`
	ClusterID  int       `db:"cluster_id"`
	WindowDays int       `db:"window_days"`
}

type ClusterProfile struct {
	ClusterID   int     `db:"cluster_id"`
	WindowDays  int     `db:"window_days"`
	Label       string  `db:"label"`
	Description string  `db:"description"`
	AvgZScore   float64 `db:"avg_zscore"`
	SampleCount int     `db:"sample_count"`
}

type FactorExposure struct {
	Time     time.Time `db:"time"`
	AssetID  int       `db:"asset_id"`
	Factor   string    `db:"factor"`
	Beta     float64   `db:"beta"`
	RSquared float64   `db:"r_squared"`
}

type ChangePoint struct {
	ID           int       `db:"id"`
	DetectedAt   time.Time `db:"detected_at"`
	AssetAID     int       `db:"asset_a_id"`
	AssetBID     int       `db:"asset_b_id"`
	WindowDays   int       `db:"window_days"`
	ChangeDate   time.Time `db:"change_date"`
	ZScoreBefore float64   `db:"zscore_before"`
	ZScoreAfter  float64   `db:"zscore_after"`
	Magnitude    float64   `db:"magnitude"`
}

type AnomalyEpisode struct {
    ID           int       `db:"id"`
    AssetAID     int       `db:"asset_a_id"`
    AssetBID     int       `db:"asset_b_id"`
    WindowDays   int       `db:"window_days"`
    EpisodeStart time.Time `db:"episode_start"`
    EpisodeEnd   time.Time `db:"episode_end"`
    PeakZScore   float64   `db:"peak_zscore"`
    DurationDays int       `db:"duration_days"`
}