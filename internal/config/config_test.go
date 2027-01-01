package config

import (
	"log/slog"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/auth"
)

func envFrom(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

// required tem as variáveis da API que não possuem padrão.
func required(changes map[string]string) map[string]string {
	env := map[string]string{
		"MONGO_URI": "mongodb://db", "AUTH_ISSUER_URL": "http://localhost/realms/r",
		"AUTH_JWKS_URL": "https://keycloak/certs", "AUTH_AUDIENCE": "api",
	}
	maps.Copy(env, changes)
	return env
}

var wantAuth = auth.Config{IssuerURL: "http://localhost/realms/r", JWKSURL: "https://keycloak/certs", Audience: "api"}

func TestLoadValid(t *testing.T) {
	tests := map[string]struct {
		env  map[string]string
		want Config
	}{
		"defaults": {
			env: required(nil),
			want: Config{
				HTTPAddr: ":8080", LogLevel: slog.LevelInfo, ShutdownTimeout: 8 * time.Second,
				MongoURI: "mongodb://db", MongoDatabase: "order_processing", Auth: wantAuth,
			},
		},
		"custom values": {
			env: required(map[string]string{
				"HTTP_ADDR": "127.0.0.1:9090", "LOG_LEVEL": "debug", "SHUTDOWN_TIMEOUT": "500ms",
				"MONGO_DATABASE": "other",
			}),
			want: Config{
				HTTPAddr: "127.0.0.1:9090", LogLevel: slog.LevelDebug, ShutdownTimeout: 500 * time.Millisecond,
				MongoURI: "mongodb://db", MongoDatabase: "other", Auth: wantAuth,
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := Load(envFrom(tt.env))
			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("Load() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestLoadInvalid(t *testing.T) {
	tests := map[string]struct{ key, value string }{
		"address without port":  {"HTTP_ADDR", "localhost"},
		"non-numeric port":      {"HTTP_ADDR", ":abc"},
		"port out of range":     {"HTTP_ADDR", ":70000"},
		"unknown log level":     {"LOG_LEVEL", "verbose"},
		"duration without unit": {"SHUTDOWN_TIMEOUT", "8"},
		"zero duration":         {"SHUTDOWN_TIMEOUT", "0s"},
		"negative duration":     {"SHUTDOWN_TIMEOUT", "-1s"},
		"missing mongo URI":     {"MONGO_URI", ""},
		"missing issuer":        {"AUTH_ISSUER_URL", ""},
		"issuer without scheme": {"AUTH_ISSUER_URL", "localhost:8180"},
		"keys by file":          {"AUTH_JWKS_URL", "file:///certs"},
		"malformed URL":         {"AUTH_JWKS_URL", "http://a b"},
		"missing audience":      {"AUTH_AUDIENCE", ""},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := Load(envFrom(required(map[string]string{tt.key: tt.value})))
			if err == nil {
				t.Fatalf("Load() with %s=%q: expected error", tt.key, tt.value)
			}
			if !strings.Contains(err.Error(), tt.key) {
				t.Errorf("error %q does not mention %s", err, tt.key)
			}
		})
	}
}

func TestLoadReportsAllErrors(t *testing.T) {
	_, err := Load(envFrom(map[string]string{
		"HTTP_ADDR": "x", "LOG_LEVEL": "x", "SHUTDOWN_TIMEOUT": "x",
	}))
	if err == nil {
		t.Fatal("Load() expected error")
	}
	for _, key := range []string{"HTTP_ADDR", "LOG_LEVEL", "SHUTDOWN_TIMEOUT", "MONGO_URI", "AUTH_ISSUER_URL", "AUTH_JWKS_URL", "AUTH_AUDIENCE"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not mention %s", err, key)
		}
	}
}

func TestLoadMigrate(t *testing.T) {
	const uri = "mongodb://localhost:27017"
	tests := map[string]struct {
		env  map[string]string
		want Migrate
	}{
		"defaults": {
			env:  map[string]string{"MONGO_URI": uri},
			want: Migrate{MongoURI: uri, MongoDatabase: "order_processing", LogLevel: slog.LevelInfo},
		},
		"custom values": {
			env:  map[string]string{"MONGO_URI": uri, "MONGO_DATABASE": "other", "LOG_LEVEL": "warn"},
			want: Migrate{MongoURI: uri, MongoDatabase: "other", LogLevel: slog.LevelWarn},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := LoadMigrate(envFrom(tt.env))
			if err != nil {
				t.Fatalf("LoadMigrate() unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("LoadMigrate() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestLoadMigrateReportsAllErrors(t *testing.T) {
	_, err := LoadMigrate(envFrom(map[string]string{"LOG_LEVEL": "x"}))
	if err == nil {
		t.Fatal("LoadMigrate() expected error")
	}
	for _, key := range []string{"MONGO_URI", "LOG_LEVEL"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not mention %s", err, key)
		}
	}
}

func TestLoadBackground(t *testing.T) {
	got, err := LoadBackground(envFrom(map[string]string{
		"MONGO_URI": "mongodb://db", "KAFKA_BROKERS": "a:9092, b:9093", "LOG_LEVEL": "warn",
	}))
	if err != nil {
		t.Fatalf("LoadBackground() unexpected error: %v", err)
	}
	want := Background{
		MongoURI: "mongodb://db", MongoDatabase: "order_processing",
		KafkaBrokers: []string{"a:9092", "b:9093"}, LogLevel: slog.LevelWarn,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("LoadBackground() = %+v, want %+v", got, want)
	}
}

func TestLoadBackgroundInvalid(t *testing.T) {
	for _, brokers := range []string{"", "a", "a:9092,", "a:x"} {
		_, err := LoadBackground(envFrom(map[string]string{"KAFKA_BROKERS": brokers, "LOG_LEVEL": "x"}))
		if err == nil {
			t.Fatalf("KAFKA_BROKERS=%q: expected error", brokers)
		}
		for _, key := range []string{"MONGO_URI", "KAFKA_BROKERS", "LOG_LEVEL"} {
			if !strings.Contains(err.Error(), key) {
				t.Errorf("KAFKA_BROKERS=%q: error %q does not mention %s", brokers, err, key)
			}
		}
	}
}
