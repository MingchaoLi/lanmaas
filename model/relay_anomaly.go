package model

import (
	"context"
	"errors"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	gormlogger "gorm.io/gorm/logger"
)

type RelayAnomalyRequestID struct {
	ID     string `json:"id"`
	Source string `json:"source"`
}

// RelayAnomalyMetrics contains only observed, export-safe timings and finalized
// consume-log values. Pointers keep an observed zero distinct from missing data.
type RelayAnomalyMetrics struct {
	HTTPStartedAtMS  *int64 `json:"http_started_at_ms,omitempty"`
	HTTPFinishedAtMS *int64 `json:"http_finished_at_ms,omitempty"`
	HTTPDurationMS   *int64 `json:"http_duration_ms,omitempty"`
	HTTPStatusCode   *int   `json:"http_status_code,omitempty"`
	UseTimeSeconds   *int   `json:"use_time_seconds,omitempty"`
	FirstResponseMS  *int64 `json:"first_response_ms,omitempty"`
	PromptTokens     *int   `json:"prompt_tokens,omitempty"`
	CompletionTokens *int   `json:"completion_tokens,omitempty"`
	CacheReadTokens  *int64 `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens *int64 `json:"cache_write_tokens,omitempty"`
	Quota            *int   `json:"quota,omitempty"`
	UsageEstimated   *bool  `json:"usage_estimated,omitempty"`
}

// RelayAnomalyLogObserverKey is set only for relays with anomaly capture enabled.
const RelayAnomalyLogObserverKey = "relay_anomaly_capture"

// RelayAnomaly is written once for a failed or anomalous relay attempt.
// Payload is withheld by metadata queries and is only used by root detail reads.
type RelayAnomaly struct {
	ID                      int64                   `json:"id" gorm:"primaryKey;index:idx_relay_anomalies_time,priority:2"`
	CreatedAt               int64                   `json:"created_at" gorm:"not null;index:idx_relay_anomalies_time,priority:1;index:idx_relay_anomalies_kind_time,priority:2"`
	RequestID               string                  `json:"request_id" gorm:"size:64;not null;uniqueIndex:idx_relay_anomalies_attempt,priority:1"`
	Attempt                 int                     `json:"attempt" gorm:"not null;uniqueIndex:idx_relay_anomalies_attempt,priority:2"`
	UpstreamRequestID       string                  `json:"upstream_request_id,omitempty" gorm:"size:128;index"`
	UpstreamRequestIDSource string                  `json:"upstream_request_id_source,omitempty" gorm:"size:64"`
	UpstreamRequestIDs      []RelayAnomalyRequestID `json:"upstream_request_id_alternates,omitempty" gorm:"serializer:json"`
	ChannelID               int                     `json:"channel_id" gorm:"index"`
	ModelName               string                  `json:"model_name"`
	Username                string                  `json:"username,omitempty"`
	Group                   string                  `json:"group,omitempty"`
	TokenName               string                  `json:"token_name,omitempty"`
	Kind                    string                  `json:"kind" gorm:"size:32;not null;index:idx_relay_anomalies_kind_time,priority:1"`
	IsStream                bool                    `json:"is_stream"`
	StatusCode              int                     `json:"status_code"`
	UpstreamStatusCode      int                     `json:"upstream_status_code,omitempty"`
	ClientStatusCode        int                     `json:"client_status_code,omitempty"`
	ErrorCode               string                  `json:"error_code,omitempty" gorm:"size:128"`
	UsageProtocol           string                  `json:"protocol,omitempty" gorm:"size:32"`
	UsageIssueCode          string                  `json:"issue_code,omitempty" gorm:"size:64"`
	UsageFields             []string                `json:"affected_fields,omitempty" gorm:"serializer:json"`
	StreamEndReason         string                  `json:"stream_end_reason,omitempty" gorm:"size:32"`
	Metrics                 *RelayAnomalyMetrics    `json:"metrics,omitempty" gorm:"serializer:json"`
	Payload                 common.RawMessage       `json:"payload,omitempty" gorm:"serializer:json"`
}

type RelayAnomalyFilter struct {
	StartTimestamp    int64
	EndTimestamp      int64
	RequestID         string
	UpstreamRequestID string
	ChannelID         int
	ModelName         string
	Username          string
	Group             string
	TokenName         string
	Kind              string
}

var ErrRelayAnomaliesUnsupported = errors.New("relay anomaly storage is unavailable for this log database")

func (f RelayAnomalyFilter) query(ctx context.Context) (*gorm.DB, error) {
	if LOG_DB == nil || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return nil, ErrRelayAnomaliesUnsupported
	}
	tx := LOG_DB.WithContext(ctx).Model(&RelayAnomaly{})
	if f.StartTimestamp > 0 {
		tx = tx.Where("created_at >= ?", f.StartTimestamp)
	}
	if f.EndTimestamp > 0 {
		tx = tx.Where("created_at <= ?", f.EndTimestamp)
	}
	if f.ChannelID > 0 {
		tx = tx.Where("channel_id = ?", f.ChannelID)
	}
	for _, field := range [...]struct{ column, value string }{
		{"request_id", f.RequestID}, {"upstream_request_id", f.UpstreamRequestID},
		{"token_name", f.TokenName}, {"kind", f.Kind}, {"group", f.Group},
	} {
		if field.value != "" {
			tx = tx.Where(clause.Eq{Column: clause.Column{Name: field.column}, Value: field.value})
		}
	}
	for _, field := range [...]struct{ column, value string }{{"model_name", f.ModelName}, {"username", f.Username}} {
		var err error
		tx, err = applyExplicitLogTextFilter(tx, field.column, field.value)
		if err != nil {
			return nil, err
		}
	}
	return tx, nil
}

func SaveRelayAnomaly(ctx context.Context, row *RelayAnomaly) error {
	if LOG_DB == nil || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return ErrRelayAnomaliesUnsupported
	}
	return LOG_DB.WithContext(ctx).Session(&gorm.Session{Logger: gormlogger.Discard}).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "request_id"}, {Name: "attempt"}}, DoNothing: true,
	}).Create(row).Error
}

func ListRelayAnomalies(ctx context.Context, filter RelayAnomalyFilter, offset, limit int) ([]RelayAnomaly, int64, error) {
	tx, err := filter.query(ctx)
	if err != nil {
		return nil, 0, err
	}
	var total int64
	if err := tx.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return nil, 0, err
	}
	rows := []RelayAnomaly{}
	err = tx.Omit("payload").Order("created_at DESC, id DESC").Offset(offset).Limit(limit).Find(&rows).Error
	return rows, total, err
}

func StreamRelayAnomalies(ctx context.Context, filter RelayAnomalyFilter, emit func(*RelayAnomaly) error) error {
	tx, err := filter.query(ctx)
	if err != nil {
		return err
	}
	rows, err := tx.Omit("payload").Order("created_at DESC, id DESC").Rows()
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var row RelayAnomaly
		if err := tx.ScanRows(rows, &row); err != nil {
			return err
		}
		if err := emit(&row); err != nil {
			return err
		}
	}
	return rows.Err()
}

func GetRelayAnomaly(ctx context.Context, id int64) (*RelayAnomaly, error) {
	if LOG_DB == nil || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return nil, ErrRelayAnomaliesUnsupported
	}
	var row RelayAnomaly
	if err := LOG_DB.WithContext(ctx).Where("id = ?", id).Take(&row).Error; err != nil {
		return nil, err
	}
	return &row, nil
}
