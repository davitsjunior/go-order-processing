package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	deadLetterSuffix = ".dlq"

	// Dobro do limite do tópico original: a mensagem ganha cabeçalhos e, sem essa folga,
	// uma do tamanho máximo nunca seria aceita. O tópico precisa do mesmo max.message.bytes.
	deadLetterMaxBytes = 2 << 20

	// O motivo pode conter trechos da mensagem e ser tão grande quanto ela.
	maxReasonBytes = 1000
)

// Cabeçalhos acrescentados às mensagens da DLQ.
const (
	headerReason    = "dlq.reason"
	headerTopic     = "dlq.original_topic"
	headerPartition = "dlq.original_partition"
	headerOffset    = "dlq.original_offset"
)

// DeadLetterTopic retorna o nome da DLQ (Dead Letter Queue) de um tópico: para onde vão
// as mensagens que o consumidor desistiu de processar.
func DeadLetterTopic(topic string) string {
	return topic + deadLetterSuffix
}

// sendToDeadLetter copia a mensagem para a DLQ e espera a confirmação do Kafka. Uma
// mensagem sem resposta até o fim de ctx conta como falha, embora ainda possa ser
// entregue: a DLQ pode ter duplicatas.
func sendToDeadLetter(ctx context.Context, client *kgo.Client, r *kgo.Record, reason error) error {
	text := reason.Error()
	if len(text) > maxReasonBytes {
		text = strings.ToValidUTF8(text[:maxReasonBytes], "") // o corte pode partir um caractere
	}
	record := &kgo.Record{
		Topic: DeadLetterTopic(r.Topic),
		Key:   r.Key,
		Value: r.Value,
		Headers: append(slices.Clone(r.Headers),
			kgo.RecordHeader{Key: headerReason, Value: []byte(text)},
			kgo.RecordHeader{Key: headerTopic, Value: []byte(r.Topic)},
			kgo.RecordHeader{Key: headerPartition, Value: strconv.AppendInt(nil, int64(r.Partition), 10)},
			kgo.RecordHeader{Key: headerOffset, Value: strconv.AppendInt(nil, r.Offset, 10)},
		),
	}

	// O cliente nem sempre cumpre o prazo de ctx, como em Producer.send.
	done := make(chan error, 1)
	client.Produce(ctx, record, func(_ *kgo.Record, err error) { done <- err })
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		err = errNoResponse
	}
	if errors.Is(err, kerr.UnknownTopicID) {
		// O tópico foi recriado. O cliente insistiria no identificador antigo até ser
		// reiniciado; descartá-lo faz a próxima tentativa buscar o novo.
		client.PurgeTopicsFromProducing(record.Topic)
	}
	if err != nil {
		return fmt.Errorf("send to %s: %w", record.Topic, err)
	}
	return nil
}
