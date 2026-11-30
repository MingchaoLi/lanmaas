package model

import (
	"encoding/json"
	"math"
	"strings"

	"github.com/QuantumNous/new-api/common"
)

type tokenStatisticsMetadata struct {
	Semantic        string `json:"usage_semantic"`
	InputTotal      *int64 `json:"input_tokens_total"`
	CacheRead       *int64 `json:"cache_tokens"`
	CacheWrite      *int64 `json:"cache_write_tokens"`
	CacheCreation   *int64 `json:"cache_creation_tokens"`
	CacheCreation5m *int64 `json:"cache_creation_tokens_5m"`
	CacheCreation1h *int64 `json:"cache_creation_tokens_1h"`
	Local           bool   `json:"local_count_tokens"`
	Estimated       bool   `json:"usage_estimated"`
	Admin           struct {
		BillingPath string `json:"usage_billing_path"`
		Local       bool   `json:"local_count_tokens"`
	} `json:"admin_info"`
}

// TokenStatistics is the reporting count for a consumption log. Version 0
// retains the recorded counters when the cache semantics cannot be determined.
// Estimated is independent of the version because an estimate can use a known
// counting convention.
type TokenStatistics struct {
	Input     int64 `json:"input"`
	Output    int64 `json:"output"`
	Total     int64 `json:"total"`
	Version   int   `json:"version"`
	Estimated bool  `json:"estimated"`
}

// TokenUsageStatistics is a reporting fact and never a settlement input.
func (log *Log) TokenUsageStatistics() TokenStatistics {
	var metadata tokenStatisticsMetadata
	if log.Other != "" && common.UnmarshalJsonStr(log.Other, &metadata) != nil {
		metadata = tokenStatisticsMetadata{}
	}
	return calculateTokenStatistics(log.PromptTokens, log.CompletionTokens, metadata)
}

// dashboardMetadataFromLogOther reads the known in-memory usage facts. Ordinary
// requests without a separate input total or Anthropic cache use the raw count.
func dashboardMetadataFromLogOther(other *LogOther) (metadata tokenStatisticsMetadata) {
	if other == nil {
		return metadata
	}
	var ok bool
	metadata.Semantic, ok = dashboardLogValue[string](other.public["usage_semantic"])
	if !ok {
		return tokenStatisticsMetadata{}
	}
	metadata.Admin.BillingPath, ok = dashboardLogValue[string](other.adminInfo["usage_billing_path"])
	if !ok {
		return tokenStatisticsMetadata{}
	}

	metadata.Local, ok = dashboardLogValue[bool](other.public["local_count_tokens"])
	if !ok {
		return tokenStatisticsMetadata{}
	}
	metadata.Estimated, ok = dashboardLogValue[bool](other.public["usage_estimated"])
	if !ok {
		return tokenStatisticsMetadata{}
	}
	metadata.Admin.Local, ok = dashboardLogValue[bool](other.adminInfo["local_count_tokens"])
	if !ok {
		return tokenStatisticsMetadata{}
	}

	if other.public["input_tokens_total"] == nil && metadata.usageSemantic() != "anthropic" {
		return metadata
	}

	fields := [...]struct {
		key string
		to  **int64
	}{
		{"input_tokens_total", &metadata.InputTotal},
		{"cache_tokens", &metadata.CacheRead},
		{"cache_write_tokens", &metadata.CacheWrite},
		{"cache_creation_tokens", &metadata.CacheCreation},
		{"cache_creation_tokens_5m", &metadata.CacheCreation5m},
		{"cache_creation_tokens_1h", &metadata.CacheCreation1h},
	}
	var counts [len(fields)]int64
	for i, field := range fields {
		switch value := other.public[field.key].(type) {
		case nil:
			continue
		case int:
			counts[i] = int64(value)
		case int64:
			counts[i] = value
		default:
			return tokenStatisticsMetadata{}
		}
		*field.to = &counts[i]
	}
	return metadata
}

// dashboardLogValue accepts the nil/missing and typed scalar forms written to LogOther.
func dashboardLogValue[T bool | string](value any) (T, bool) {
	scalar, ok := value.(T)
	return scalar, ok || value == nil
}

func (m tokenStatisticsMetadata) usageSemantic() string {
	if m.Semantic != "" {
		return m.Semantic
	}
	switch m.Admin.BillingPath {
	case "billing-usage-openai", "billing-usage-openai-estimated":
		return "openai"
	case "billing-usage-anthropic", "billing-usage-anthropic-estimated":
		return "anthropic"
	case "billing-usage-gemini", "billing-usage-gemini-estimated":
		return "gemini"
	}
	return ""
}

func calculateTokenStatistics(promptTokens, completionTokens int, metadata tokenStatisticsMetadata) TokenStatistics {
	path := metadata.Admin.BillingPath
	stats := TokenStatistics{
		Input:     int64(max(promptTokens, 0)),
		Output:    int64(max(completionTokens, 0)),
		Estimated: metadata.Estimated || metadata.Local || metadata.Admin.Local || path == "local" || strings.HasSuffix(path, "-estimated"),
	}
	maxInput := int64(math.MaxInt64) - stats.Output
	stats.Total = min(stats.Input, maxInput) + stats.Output
	if promptTokens < 0 || completionTokens < 0 {
		return stats
	}
	if input := metadata.InputTotal; input != nil {
		if *input >= 0 && *input <= maxInput {
			stats.Input, stats.Total, stats.Version = *input, *input+stats.Output, 1
		}
		return stats
	}
	if stats.Input > maxInput {
		return stats
	}

	// Only recorded usage semantics can establish whether input already
	// includes cache tokens. Request conversions do not establish that.
	switch metadata.usageSemantic() {
	case "openai", "gemini":
		stats.Version = 1
		return stats
	case "anthropic":
		if metadata.CacheRead == nil || *metadata.CacheRead < 0 {
			return stats
		}
	default:
		return stats
	}

	// Aggregate cache writes and TTL breakdowns can cover the same tokens.
	var write int64
	for _, count := range []*int64{metadata.CacheCreation5m, metadata.CacheCreation1h} {
		if count != nil {
			if *count < 0 || *count > math.MaxInt64-write {
				return stats
			}
			write += *count
		}
	}
	for _, count := range []*int64{metadata.CacheCreation, metadata.CacheWrite} {
		if count != nil {
			if *count < 0 {
				return stats
			}
			write = max(write, *count)
		}
	}
	read := *metadata.CacheRead
	if read > maxInput-stats.Input || write > maxInput-stats.Input-read {
		return stats
	}
	stats.Input += read + write
	stats.Total = stats.Input + stats.Output
	stats.Version = 1
	return stats
}

// appendTokenStatistics annotates exported metadata without rewriting stored
// logs. Reports must retain version/estimated alongside the normalized total.
func (log *Log) appendTokenStatistics() {
	statistics := log.TokenUsageStatistics()
	values := make(map[string]json.RawMessage)
	if log.Other != "" && common.Unmarshal([]byte(log.Other), &values) != nil {
		return
	}
	if values == nil {
		values = make(map[string]json.RawMessage)
	}
	encoded, err := common.Marshal(statistics)
	if err != nil {
		return
	}
	values["token_statistics"] = encoded
	if encoded, err = common.Marshal(values); err == nil {
		log.Other = string(encoded)
	}
}
