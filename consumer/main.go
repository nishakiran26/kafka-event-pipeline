package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"time"

	_ "github.com/denisenkom/go-mssqldb"
	"github.com/go-redis/redis/v8"
	"github.com/segmentio/kafka-go"
)

type Event struct {
	EventId   string          `json:"eventId"`
	EventType string          `json:"eventType"`
	Payload   json.RawMessage `json:"payload"`
}

func main() {
	db, _ := sql.Open("sqlserver", "sqlserver://sa:Password@123@mssql:1433?database=master")
	rdb := redis.NewClient(&redis.Options{Addr: "redis:6379"})

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"kafka:9092"},
		Topic:   "events",
		GroupID: "event-consumer-group",
	})

	for {
		msg, _ := r.ReadMessage(context.Background())
		start := time.Now()

		var e Event
		if err := json.Unmarshal(msg.Value, &e); err != nil {
			rdb.LPush(context.Background(), "dlq", string(msg.Value))
			continue
		}

		log.Printf("eventId=%s type=%s", e.EventId, e.EventType)

		err := handle(db, e)
		if err != nil {
			rdb.LPush(context.Background(), "dlq", string(msg.Value))
		}

		log.Printf("eventId=%s db_latency_ms=%d",
			e.EventId, time.Since(start).Milliseconds())
	}
}

func handle(db *sql.DB, e Event) error {
	switch e.EventType {
	case "UserCreated":
		var p struct {
			UserId string
			Name   string
			Email  string
		}
		json.Unmarshal(e.Payload, &p)
		_, err := db.Exec(`
		MERGE Users t USING (SELECT ? UserId, ? Name, ? Email) s
		ON t.UserId=s.UserId
		WHEN MATCHED THEN UPDATE SET Name=s.Name, Email=s.Email
		WHEN NOT MATCHED THEN INSERT VALUES (s.UserId,s.Name,s.Email)
		`, p.UserId, p.Name, p.Email)
		return err

	case "OrderPlaced":
		var p struct {
			OrderId string
			UserId  string
			Amount  float64
		}
		json.Unmarshal(e.Payload, &p)
		_, err := db.Exec(`
		MERGE Orders t USING (SELECT ? OrderId, ? UserId, ? Amount) s
		ON t.OrderId=s.OrderId
		WHEN NOT MATCHED THEN INSERT VALUES (s.OrderId,s.UserId,s.Amount,GETDATE())
		`, p.OrderId, p.UserId, p.Amount)
		return err

	case "PaymentSettled":
		var p struct {
			OrderId string
			Status  string
		}
		json.Unmarshal(e.Payload, &p)
		_, err := db.Exec(`
		MERGE Payments t USING (SELECT ? OrderId, ? Status) s
		ON t.OrderId=s.OrderId
		WHEN MATCHED THEN UPDATE SET Status=s.Status
		WHEN NOT MATCHED THEN INSERT VALUES (s.OrderId,s.Status)
		`, p.OrderId, p.Status)
		return err
	}
	return nil
}
