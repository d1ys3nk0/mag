package history

import (
	"github.com/d1ys3nk0/mag/internal/contextusage"
	"time"
)

type Context = contextusage.Context
type Event struct {
	KeyID, KeyAlias, Group, ChatID, Title, Model string
	Started                                      time.Time
	Usage                                        map[string]uint64
	Context                                      *Context
}
type Session struct {
	ID                  string                       `json:"id"`
	KeyID               string                       `json:"key_id"`
	KeyAlias            string                       `json:"key_alias"`
	Group               string                       `json:"group"`
	Title               string                       `json:"title"`
	Models              []string                     `json:"models"`
	Started             time.Time                    `json:"started"`
	LastActivity        time.Time                    `json:"last_activity"`
	FirstInput          *uint64                      `json:"first_input"`
	Context             *Context                     `json:"context"`
	Usage               map[string]uint64            `json:"usage"`
	ModelUsage          map[string]map[string]uint64 `json:"model_usage"`
	ModelRequests       map[string]uint64            `json:"model_requests"`
	ModelMissingUsage   map[string]uint64            `json:"model_missing_usage"`
	TotalTokens         uint64                       `json:"total_tokens"`
	CachedInputObserved uint64                       `json:"cached_input_observations"`
	CachedInputShare    *float64                     `json:"cached_input_share"`
	UsageComplete       bool                         `json:"usage_complete"`
	Requests            uint64                       `json:"requests"`
	MissingUsage        uint64                       `json:"missing_usage"`
	ExplicitTitle       bool                         `json:"explicit_title,omitempty"`
}
type ListOptions struct {
	KeyID, Group, Model, Search, Sort string
	Desc                              bool
	Limit, Offset                     int
	Since, Until                      time.Time
}
type Page struct {
	Sessions []Session `json:"sessions"`
	Total    int       `json:"total"`
}
type Aggregate struct {
	KeyID        string            `json:"key_id"`
	Group        string            `json:"group"`
	Model        string            `json:"model"`
	Anonymous    bool              `json:"anonymous"`
	Requests     uint64            `json:"requests"`
	MissingUsage uint64            `json:"missing_usage"`
	Usage        map[string]uint64 `json:"usage"`
}
type Snapshot struct {
	SessionCount  uint64            `json:"session_count"`
	SessionsByKey map[string]uint64 `json:"sessions_by_key"`
	Keys          map[string]string `json:"keys"`
	Aggregates    []Aggregate       `json:"aggregates"`
}
type SummaryOptions struct {
	Since, Until        time.Time
	KeyID, Group, Model string
	Threshold           uint64
}
type Summary struct {
	Sessions     uint64       `json:"sessions"`
	Diagnosed    uint64       `json:"diagnosed"`
	Overloaded   uint64       `json:"overloaded"`
	Continuation uint64       `json:"continuation"`
	UnknownStart uint64       `json:"unknown_start"`
	Partial      uint64       `json:"partial"`
	Keys         []KeySummary `json:"keys"`
	Uncertain    *Cohort      `json:"uncertain"`
}
type KeySummary struct {
	KeyID         string   `json:"key_id"`
	Diagnosed     uint64   `json:"diagnosed"`
	Overloaded    uint64   `json:"overloaded"`
	MedianService *float64 `json:"median_service"`
	MedianMCP     *float64 `json:"median_mcp"`
}

type Cohort struct {
	Diagnosed  uint64       `json:"diagnosed"`
	Overloaded uint64       `json:"overloaded"`
	Keys       []KeySummary `json:"keys"`
}
