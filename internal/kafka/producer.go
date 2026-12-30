// Package kafka reúne o acesso ao Kafka.
package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/davitsjunior/go-order-processing/internal/outbox"
)

// TopicOrdersCreated recebe os pedidos a processar. O sufixo permite criar uma versão
// incompatível da mensagem sem afetar os consumidores atuais.
const TopicOrdersCreated = "orders.created.v1"

var errNoResponse = errors.New("no response from kafka before the deadline")

// Producer publica eventos em um tópico. Implementa outbox.Publisher.
type Producer struct {
	client *kgo.Client
}

// NewProducer cria um Producer sem acessar a rede: um broker fora do ar aparece como
// falha ao publicar.
func NewProducer(brokers []string, topic string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Sem isto, uma mensagem enviada e sem resposta ignoraria o prazo do contexto.
		// O risco é duplicá-la, o que o Outbox já admite.
		kgo.AllowIdempotentProduceCancellation(),
	)
	if err != nil {
		return nil, fmt.Errorf("configure kafka producer: %w", err)
	}
	return &Producer{client: client}, nil
}

// Publish envia os eventos e espera a confirmação de cada um.
//
// O Kafka recusa lotes inteiros, mesmo que só uma mensagem seja inválida. Por isso, os
// eventos de um lote recusado são reenviados um a um: a falha só é definitiva para quem
// for recusado sozinho.
func (p *Producer) Publish(ctx context.Context, events []outbox.Event) []error {
	results := p.send(ctx, events)
	if len(events) == 1 {
		return results
	}
	for i, err := range results {
		if errors.Is(err, outbox.ErrPermanent) {
			results[i] = p.send(ctx, events[i:i+1])[0]
		}
	}
	return results
}

// send retorna no máximo quando ctx terminar. O cliente nem sempre cumpre esse prazo:
// com o broker parado, por exemplo, ele espera a tentativa de conexão. Eventos sem
// resposta contam como falha temporária, embora ainda possam ser entregues.
func (p *Producer) send(ctx context.Context, events []outbox.Event) []error {
	type result struct {
		index int
		err   error
	}
	// O buffer permite que respostas atrasadas não bloqueiem o cliente.
	done := make(chan result, len(events))
	for i, e := range events {
		record := &kgo.Record{Key: []byte(e.Key), Value: []byte(e.Payload)}
		p.client.Produce(ctx, record, func(_ *kgo.Record, err error) {
			done <- result{i, classify(err)}
		})
	}

	results := make([]error, len(events))
	for i := range results {
		results[i] = errNoResponse
	}
	for range events {
		select {
		case r := <-done:
			results[r.index] = r.err
		case <-ctx.Done():
			return results
		}
	}
	return results
}

// Close encerra as conexões.
func (p *Producer) Close() {
	p.client.Close()
}

// classify marca como definitivas só as falhas causadas pelo próprio conteúdo. As de
// ambiente, como tópico inexistente ou falta de permissão, podem ser corrigidas.
func classify(err error) error {
	if errors.Is(err, kerr.MessageTooLarge) || errors.Is(err, kerr.InvalidRecord) {
		return fmt.Errorf("%w: %w", outbox.ErrPermanent, err)
	}
	return err
}
