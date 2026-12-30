// Package mongodb reúne o acesso ao MongoDB.
package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const (
	// Tempo máximo para encontrar um servidor disponível. O padrão do driver é 30 s.
	serverSelectionTimeout = 10 * time.Second
	disconnectTimeout      = 5 * time.Second
)

// Connect abre a conexão e confirma que o primary responde. mongo.Connect sozinho
// não acessa a rede: sem o Ping, um endereço errado só falharia no primeiro uso.
// As opções em opts complementam ou substituem as padrão.
func Connect(ctx context.Context, uri string, opts ...*options.ClientOptions) (*mongo.Client, error) {
	base := options.Client().
		ApplyURI(uri).
		SetServerSelectionTimeout(serverSelectionTimeout)
	client, err := mongo.Connect(append([]*options.ClientOptions{base}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("configure mongodb client: %w", err)
	}
	if err := Ping(ctx, client); err != nil {
		return nil, errors.Join(err, Disconnect(ctx, client))
	}
	return client, nil
}

// Ping confirma que o primary, o único que aceita gravações, responde.
func Ping(ctx context.Context, client *mongo.Client) error {
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		return fmt.Errorf("ping mongodb: %w", err)
	}
	return nil
}

// Disconnect fecha as conexões mesmo que ctx já esteja cancelado.
func Disconnect(ctx context.Context, client *mongo.Client) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), disconnectTimeout)
	defer cancel()
	if err := client.Disconnect(ctx); err != nil {
		return fmt.Errorf("disconnect mongodb: %w", err)
	}
	return nil
}
