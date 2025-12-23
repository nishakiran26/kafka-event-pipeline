package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

func send(w *kafka.Writer, key string, event any) {
	b, _ := json.Marshal(event)
	err := w.WriteMessages(context.Background(),
		kafka.Message{Key: []byte(key), Value: b},
	)
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	w := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "events",
	})

	send(w, "U1", map[string]any{
		"eventId":   uuid.New().String(),
		"eventType": "UserCreated",
		"payload": map[string]any{
			"userId": "U1",
			"name":   "Nisha",
			"email":  "nisha@gmail.com",
		},
	})

	send(w, "O1", map[string]any{
		"eventId":   uuid.New().String(),
		"eventType": "OrderPlaced",
		"payload": map[string]any{
			"orderId": "O1",
			"userId":  "U1",
			"amount":  500,
		},
	})

	send(w, "O1", map[string]any{
		"eventId":   uuid.New().String(),
		"eventType": "PaymentSettled",
		"payload": map[string]any{
			"orderId": "O1",
			"status":  "SETTLED",
		},
	})

	time.Sleep(2 * time.Second)
	log.Println("Events produced")
}
