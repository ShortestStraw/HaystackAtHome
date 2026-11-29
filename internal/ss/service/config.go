package service

import (
	"HaystackAtHome/internal/ss/models"
	"time"
)

// Config holds parameters for the SS gRPC service.
type Config struct {
	VolNum        int    `toml:"vol_num"`
	VolMaxSize    uint64 `toml:"vol_max_size"`
	MemLimit      uint32 `toml:"mem_limit"`
	Uid           uint64 `toml:"uid"`

	// Background compaction, see WithCompaction. Disabled while CompactInterval is 0.
	CompactInterval  time.Duration `toml:"compact_interval"`
	CompactThreshold float64       `toml:"compact_threshold"`
	CompactMinBytes  uint64        `toml:"compact_min_bytes"`
}

func DefaultConfig() Config {
	return Config{
		VolNum:           20,
		VolMaxSize:       107374182400, // 100 GiB
		CompactInterval:  0,
		CompactThreshold: compactThresholdDefault,
		CompactMinBytes:  0,
	}
}

func (cfg *Config) Validate() error {
	if cfg.MemLimit < 1024 {
		return models.NewErrInvalidParams("service mem_limit must be grater thnn 1024")
	}

	if cfg.VolNum <= 0 {
		return models.NewErrInvalidParams("service vol_num must be greater than 0")
	}

	if cfg.VolMaxSize < 1024 * 1024 {
		return models.NewErrInvalidParams("service vol_max_size must be more than 1 Mib")
	}

	if cfg.Uid == 0 {
		return models.NewErrInvalidParams("service uid must be setted and non-nil")
	}

	if cfg.CompactInterval < 0 {
		return models.NewErrInvalidParams("service compact_interval must not be negative")
	}

	if cfg.CompactThreshold < 0 || cfg.CompactThreshold > 1 {
		return models.NewErrInvalidParams("service compact_threshold must be in [0, 1]")
	}

	return nil
}