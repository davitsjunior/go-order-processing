// Package config lê e valida a configuração vinda de variáveis de ambiente.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"
)

const (
	defaultHTTPAddr = ":8080"
	defaultLogLevel = "info"
	// Menor que os 10 s que o Docker espera, por padrão, antes de matar o processo.
	defaultShutdownTimeout = "8s"
)

// Config reúne a configuração já validada da aplicação.
type Config struct {
	HTTPAddr        string
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
}

// Load monta a configuração a partir de getenv (em produção, os.Getenv).
// Todos os problemas encontrados são retornados juntos em um único erro.
func Load(getenv func(string) string) (Config, error) {
	valueOr := func(key, fallback string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return fallback
	}

	addr, addrErr := parseAddr(valueOr("HTTP_ADDR", defaultHTTPAddr))
	level, levelErr := parseLogLevel(valueOr("LOG_LEVEL", defaultLogLevel))
	timeout, timeoutErr := parsePositiveDuration(valueOr("SHUTDOWN_TIMEOUT", defaultShutdownTimeout))

	if err := errors.Join(
		wrap("HTTP_ADDR", addrErr),
		wrap("LOG_LEVEL", levelErr),
		wrap("SHUTDOWN_TIMEOUT", timeoutErr),
	); err != nil {
		return Config{}, err
	}

	return Config{HTTPAddr: addr, LogLevel: level, ShutdownTimeout: timeout}, nil
}

func wrap(key string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", key, err)
}

func parseAddr(value string) (string, error) {
	_, port, err := net.SplitHostPort(value)
	if err != nil {
		return "", err
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return "", fmt.Errorf("invalid port %q", port)
	}
	return value, nil
}

func parseLogLevel(value string) (slog.Level, error) {
	switch value {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid level %q (use debug, info, warn or error)", value)
	}
}

func parsePositiveDuration(value string) (time.Duration, error) {
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("must be positive, got %s", value)
	}
	return d, nil
}
