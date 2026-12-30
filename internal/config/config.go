// Package config lê e valida a configuração vinda de variáveis de ambiente.
package config

import (
	"cmp"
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
	defaultMongoDatabase   = "order_processing"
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

// Migrate reúne a configuração do executável de migrations.
type Migrate struct {
	MongoURI      string
	MongoDatabase string
	LogLevel      slog.Level
}

// LoadMigrate monta a configuração do executável de migrations. MONGO_URI não tem
// padrão: um valor presumido poderia alterar o banco errado.
func LoadMigrate(getenv func(string) string) (Migrate, error) {
	var uriErr error
	uri := getenv("MONGO_URI")
	if uri == "" {
		uriErr = errors.New("is required")
	}
	level, levelErr := parseLogLevel(cmp.Or(getenv("LOG_LEVEL"), defaultLogLevel))

	if err := errors.Join(wrap("MONGO_URI", uriErr), wrap("LOG_LEVEL", levelErr)); err != nil {
		return Migrate{}, err
	}
	return Migrate{
		MongoURI:      uri,
		MongoDatabase: cmp.Or(getenv("MONGO_DATABASE"), defaultMongoDatabase),
		LogLevel:      level,
	}, nil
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
