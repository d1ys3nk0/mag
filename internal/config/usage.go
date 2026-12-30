package config

import (
	"fmt"
	"time"
	_ "time/tzdata"
)

type UsageConfig struct {
	Timezone            string        `yaml:"timezone" json:"timezone"`
	CacheTTL            time.Duration `yaml:"cache_ttl" json:"cache_ttl"`
	UncertainJobTimeout time.Duration `yaml:"uncertain_job_timeout" json:"uncertain_job_timeout"`
}

func DefaultUsageConfig() UsageConfig {
	return UsageConfig{Timezone: "UTC", CacheTTL: 5 * time.Second, UncertainJobTimeout: time.Hour}
}

func (c UsageConfig) Location() (*time.Location, error) {
	if c.CacheTTL <= 0 || c.UncertainJobTimeout <= 0 {
		return nil, fmt.Errorf("usage.cache_ttl and usage.uncertain_job_timeout must be positive")
	}
	if c.Timezone == "" || c.Timezone == "Local" {
		return nil, fmt.Errorf("usage.timezone must be an IANA time zone")
	}
	zone, err := time.LoadLocation(c.Timezone)
	if err != nil {
		return nil, fmt.Errorf("usage.timezone: %w", err)
	}
	return zone, nil
}
