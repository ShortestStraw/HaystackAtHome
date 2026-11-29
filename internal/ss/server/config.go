package server

import (
	"HaystackAtHome/internal/ss/models"
	"fmt"
	"net/netip"
)

// Config holds parameters for the gRPC server and the HTTP probes server.
type Config struct {
	Addr     string `toml:"address"` // gRPC ip:port
	HTTPAddr string `toml:"http"`    // ip:port of /healthz and /readyz, probes are off if empty
}

func DefaultConfig() Config {
	return Config{
		Addr:     "",
		HTTPAddr: "",
	}
}

func (cfg *Config) Validate() error {
	if cfg.Addr == "" {
		return models.NewErrInvalidParams("service address must be specified")
	}

	if _, err := netip.ParseAddrPort(cfg.Addr); err != nil {
		return models.NewErrInvalidParams(fmt.Sprintf("service address parsing error: %s", err.Error()))
	}

	if cfg.HTTPAddr == "" {
		return nil
	}

	if _, err := netip.ParseAddrPort(cfg.HTTPAddr); err != nil {
		return models.NewErrInvalidParams(fmt.Sprintf("service http address parsing error: %s", err.Error()))
	}

	return nil
}
