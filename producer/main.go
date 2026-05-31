package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	defaultBrokers = "localhost:9092"
	defaultTopic   = "demo-topic"
	messageCount   = 5
	writeTimeout   = 10 * time.Second
)

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func parseBrokers(s string) []string {
	parts := strings.Split(s, ",")
	brokers := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			brokers = append(brokers, p)
		}
	}
	return brokers
}

func main() {
	brokers := parseBrokers(envOrDefault("KAFKA_BROKERS", defaultBrokers))
	topic := envOrDefault("KAFKA_TOPIC", defaultTopic)

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
	}
	defer writer.Close()

	log.Printf("producer started: brokers=%v topic=%s", brokers, topic)

	messages := make([]kafka.Message, 0, messageCount)
	for i := 1; i <= messageCount; i++ {
		key := fmt.Sprintf("msg-%d", i)
		value := fmt.Sprintf(`{"hello":"kafka","seq":%d}`, i)
		messages = append(messages, kafka.Message{
			Key:   []byte(key),
			Value: []byte(value),
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()

	if err := writer.WriteMessages(ctx, messages...); err != nil {
		log.Fatalf("write messages failed: %v", err)
	}

	log.Printf("sent %d messages to topic %s", len(messages), topic)
	for i, m := range messages {
		log.Printf("  [%d] key=%s value=%s", i+1, string(m.Key), string(m.Value))
	}
}
