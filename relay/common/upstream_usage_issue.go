package common

// UpstreamUsageIssue identifies response fields without retaining their values.
type UpstreamUsageIssue struct {
	Protocol string   `json:"protocol"`
	Code     string   `json:"code"`
	Fields   []string `json:"fields"`
}
