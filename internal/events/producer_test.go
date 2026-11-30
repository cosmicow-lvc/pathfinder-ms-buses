package events

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
)

type kafkaWriterStub struct {
	messages []kafka.Message
	writeErr error
	closeErr error
}

func (w *kafkaWriterStub) WriteMessages(_ context.Context, messages ...kafka.Message) error {
	w.messages = append(w.messages, messages...)
	return w.writeErr
}

func (w *kafkaWriterStub) Close() error {
	return w.closeErr
}

func TestProducerPublishesToConfiguredAndRequestedTopics(t *testing.T) {
	writer := &kafkaWriterStub{}
	producer := newProducer(writer, "events.default")

	if err := producer.Publish(context.Background(), []byte("key-1"), []byte("value-1")); err != nil {
		t.Fatal(err)
	}
	if err := producer.PublishTo(context.Background(), "events.reply", []byte("key-2"), []byte("value-2")); err != nil {
		t.Fatal(err)
	}
	if len(writer.messages) != 2 {
		t.Fatalf("expected two messages, got %d", len(writer.messages))
	}
	if writer.messages[0].Topic != "events.default" || string(writer.messages[0].Key) != "key-1" {
		t.Fatalf("unexpected default-topic message: %+v", writer.messages[0])
	}
	if writer.messages[1].Topic != "events.reply" || string(writer.messages[1].Value) != "value-2" {
		t.Fatalf("unexpected explicit-topic message: %+v", writer.messages[1])
	}
}

func TestProducerReportsPublishAndCloseErrors(t *testing.T) {
	writeErr := errors.New("write failed")
	closeErr := errors.New("close failed")
	writer := &kafkaWriterStub{writeErr: writeErr, closeErr: closeErr}
	producer := newProducer(writer, "events.default")

	if err := producer.Publish(context.Background(), nil, nil); !errors.Is(err, writeErr) {
		t.Fatalf("expected publish error, got %v", err)
	}
	if err := producer.PublishTo(context.Background(), "", nil, nil); err == nil {
		t.Fatal("expected an error for an empty topic")
	}
	if err := producer.Close(); !errors.Is(err, closeErr) {
		t.Fatalf("expected close error, got %v", err)
	}
}

func TestProducerPublishToWithHeadersPreservesBinaryCorrelationID(t *testing.T) {
	writer := &kafkaWriterStub{}
	producer := newProducer(writer, "events.default")
	binaryCorr := []byte{0x01, 0x02, 0xff, 0xfe, 0x00, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0}
	payload := []byte(`{"correlationId":"utf8-fallback-id"}`)

	err := producer.PublishToWithHeaders(
		context.Background(),
		"bus.validate.reply",
		[]byte("utf8-fallback-id"),
		payload,
		[]kafka.Header{{Key: "kafka_correlationId", Value: binaryCorr}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(writer.messages) != 1 {
		t.Fatalf("expected 1 message, got %d", len(writer.messages))
	}
	var kafkaCorrCount int
	var gotKafkaCorr []byte
	for _, h := range writer.messages[0].Headers {
		if h.Key == "kafka_correlationId" {
			kafkaCorrCount++
			gotKafkaCorr = h.Value
		}
	}
	if kafkaCorrCount != 1 {
		t.Fatalf("expected exactly 1 kafka_correlationId header, got %d", kafkaCorrCount)
	}
	if !bytes.Equal(gotKafkaCorr, binaryCorr) {
		t.Fatalf("expected binary correlationId %x, got %x", binaryCorr, gotKafkaCorr)
	}
}
