// Package config lê e valida a configuração vinda de variáveis de ambiente.
package config

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/auth"
)

const (
	defaultHTTPAddr = ":8080"
	defaultLogLevel = "info"
	// Menor que os 10 s que o Docker espera, por padrão, antes de matar o processo.
	defaultShutdownTimeout = "8s"
	defaultMongoDatabase   = "order_processing"
)

// Config reúne a configuração já validada da API.
type Config struct {
	HTTPAddr        string
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
	MongoURI        string
	MongoDatabase   string
	Auth            auth.Config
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
	uri, uriErr := requireMongoURI(getenv)
	// Sem padrões: aceitar tokens do emissor errado seria uma falha de segurança.
	issuer, issuerErr := parseHTTPURL(getenv("AUTH_ISSUER_URL"))
	jwks, jwksErr := parseHTTPURL(getenv("AUTH_JWKS_URL"))
	audience, audienceErr := require(getenv("AUTH_AUDIENCE"))

	if err := errors.Join(
		wrap("HTTP_ADDR", addrErr),
		wrap("LOG_LEVEL", levelErr),
		wrap("SHUTDOWN_TIMEOUT", timeoutErr),
		wrap("MONGO_URI", uriErr),
		wrap("AUTH_ISSUER_URL", issuerErr),
		wrap("AUTH_JWKS_URL", jwksErr),
		wrap("AUTH_AUDIENCE", audienceErr),
	); err != nil {
		return Config{}, err
	}

	return Config{
		HTTPAddr:        addr,
		LogLevel:        level,
		ShutdownTimeout: timeout,
		MongoURI:        uri,
		MongoDatabase:   valueOr("MONGO_DATABASE", defaultMongoDatabase),
		Auth:            auth.Config{IssuerURL: issuer, JWKSURL: jwks, Audience: audience},
	}, nil
}

// Migrate reúne a configuração do executável de migrations.
type Migrate struct {
	MongoURI      string
	MongoDatabase string
	LogLevel      slog.Level
}

// LoadMigrate monta a configuração do executável de migrations.
func LoadMigrate(getenv func(string) string) (Migrate, error) {
	uri, uriErr := requireMongoURI(getenv)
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

// Background reúne a configuração do Dispatcher e do Worker, que não atendem HTTP.
type Background struct {
	MongoURI      string
	MongoDatabase string
	KafkaBrokers  []string
	LogLevel      slog.Level
}

// LoadBackground monta a configuração do Dispatcher e do Worker.
func LoadBackground(getenv func(string) string) (Background, error) {
	uri, uriErr := requireMongoURI(getenv)
	brokers, brokersErr := parseBrokers(getenv("KAFKA_BROKERS"))
	level, levelErr := parseLogLevel(cmp.Or(getenv("LOG_LEVEL"), defaultLogLevel))

	if err := errors.Join(
		wrap("MONGO_URI", uriErr),
		wrap("KAFKA_BROKERS", brokersErr),
		wrap("LOG_LEVEL", levelErr),
	); err != nil {
		return Background{}, err
	}
	return Background{
		MongoURI:      uri,
		MongoDatabase: cmp.Or(getenv("MONGO_DATABASE"), defaultMongoDatabase),
		KafkaBrokers:  brokers,
		LogLevel:      level,
	}, nil
}

// parseBrokers lê uma lista de endereços host:porta separados por vírgula.
func parseBrokers(value string) ([]string, error) {
	if value == "" {
		return nil, errors.New("is required")
	}
	brokers := strings.Split(value, ",")
	for i, broker := range brokers {
		brokers[i] = strings.TrimSpace(broker)
		if _, err := parseAddr(brokers[i]); err != nil {
			return nil, err
		}
	}
	return brokers, nil
}

// requireMongoURI não presume um padrão: ele poderia levar ao banco errado.
func requireMongoURI(getenv func(string) string) (string, error) {
	return require(getenv("MONGO_URI"))
}

func require(value string) (string, error) {
	if value == "" {
		return "", errors.New("is required")
	}
	return value, nil
}

func parseHTTPURL(value string) (string, error) {
	if _, err := require(value); err != nil {
		return "", err
	}
	u, err := url.Parse(value)
	if err != nil {
		return "", err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("must be an absolute http or https URL, got %q", value)
	}
	return value, nil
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
