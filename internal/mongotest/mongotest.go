//go:build integration

// Package mongotest fornece um MongoDB real e descartável aos testes de integração.
package mongotest

import (
	"context"
	"sync"
	"testing"
	"time"

	tcmongo "github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/davitsjunior/go-order-processing/internal/mongodb"
)

// Mesma versão usada no docker-compose.yml.
const image = "mongo:7.0.50"

// Um contêiner por pacote de teste. O Testcontainers o remove quando o processo termina.
var startContainer = sync.OnceValues(func() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, err := tcmongo.Run(ctx, image, tcmongo.WithReplicaSet("rs0"))
	if err != nil {
		return "", err
	}
	uri, err := container.ConnectionString(ctx)
	return uri + "&directConnection=true", err
})

// URI retorna o endereço do MongoDB de teste, iniciando-o na primeira chamada.
func URI(t *testing.T) string {
	t.Helper()
	uri, err := startContainer()
	if err != nil {
		t.Fatalf("start mongodb container: %v", err)
	}
	return uri
}

// NewDatabase retorna um banco vazio e exclusivo do teste.
func NewDatabase(t *testing.T) *mongo.Database {
	t.Helper()
	client, err := mongodb.Connect(t.Context(), URI(t))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = mongodb.Disconnect(context.Background(), client) })
	return client.Database("test_" + bson.NewObjectID().Hex())
}
