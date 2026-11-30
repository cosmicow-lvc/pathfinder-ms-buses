package events

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer kafkaWriter
	topic  string
}

type kafkaWriter interface {
	WriteMessages(context.Context, ...kafka.Message) error
	Close() error
}

func NewProducer(brokers []string, topic string) *Producer {
	return newProducer(&kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Balancer: &kafka.LeastBytes{},
	}, topic)
}

func newProducer(writer kafkaWriter, topic string) *Producer {
	return &Producer{writer: writer, topic: topic}
}

func (p *Producer) Publish(ctx context.Context, key, value []byte) error {
	return p.PublishTo(ctx, p.topic, key, value)
}

func (p *Producer) PublishTo(ctx context.Context, topic string, key, value []byte) error {
	return p.PublishToWithHeaders(ctx, topic, key, value, nil)
}

// PublishToWithHeaders publishes a message to topic, preserving any caller-supplied
// headers verbatim. If extraHeaders already includes kafka_correlationId or
// x-correlation-id, those raw bytes take precedence over the JSON envelope field.
func (p *Producer) PublishToWithHeaders(ctx context.Context, topic string, key, value []byte, extraHeaders []kafka.Header) error {
	if topic == "" {
		return fmt.Errorf("publish kafka message: topic is required")
	}
	var envelope struct {
		CorrelationID string `json:"correlationId"`
	}
	_ = json.Unmarshal(value, &envelope)

	hasHeader := func(name string) bool {
		for _, h := range extraHeaders {
			if strings.EqualFold(h.Key, name) {
				return true
			}
		}
		return false
	}

	headers := make([]kafka.Header, 0, len(extraHeaders)+2)
	headers = append(headers, extraHeaders...)
	if envelope.CorrelationID != "" {
		if !hasHeader("x-correlation-id") {
			headers = append(headers, kafka.Header{Key: "x-correlation-id", Value: []byte(envelope.CorrelationID)})
		}
		if !hasHeader("kafka_correlationId") {
			headers = append(headers, kafka.Header{Key: "kafka_correlationId", Value: []byte(envelope.CorrelationID)})
		}
	}
	if err := p.writer.WriteMessages(ctx, kafka.Message{Topic: topic, Key: key, Value: value, Headers: headers}); err != nil {
		return fmt.Errorf("publish kafka message: %w", err)
	}
	return nil
}

func (p *Producer) Close() error {
	if err := p.writer.Close(); err != nil {
		return fmt.Errorf("close kafka producer: %w", err)
	}
	return nil
}
