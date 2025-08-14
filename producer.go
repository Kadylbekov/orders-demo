package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	if len(os.Args) < 3 {
		log.Fatal("usage: producer <brokers> <json-file>")
	}
	brokers, file := os.Args[1], os.Args[2]
	raw, err := os.ReadFile(file)
	if err != nil {
		log.Fatal(err)
	}
	var js map[string]any
	if err := json.Unmarshal(raw, &js); err != nil {
		log.Fatal("bad json:", err)
	}

	w := &kafka.Writer{Addr: kafka.TCP(brokers), Topic: "orders"}
	defer w.Close()

	msg := kafka.Message{Key: []byte(time.Now().Format(time.RFC3339Nano)), Value: raw}
	if err := w.WriteMessages(context.Background(), msg); err != nil {
		log.Fatal(err)
	}
	log.Println("sent")
}
