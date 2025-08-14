package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"orders-demo/internal/db"
	"orders-demo/internal/model"
)

type Handler struct {
	Reader *kafka.Reader
	Repo   *db.Repo
	OnSet  func(model.Order)
}

func NewReader(brokers, topic, group string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:         []string{brokers},
		Topic:           topic,
		GroupID:         group,
		CommitInterval:  0, // коммитим вручную
		ReadLagInterval: -1,
		MaxWait:         500 * time.Millisecond,
	})
}

func (h *Handler) Run(ctx context.Context) error {
	for {
		m, err := h.Reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		var o model.Order
		if err := json.Unmarshal(m.Value, &o); err != nil {
			log.Printf("bad message: %v", err)
			_ = h.Reader.CommitMessages(ctx, m) // пропускаем мусор
			continue
		}
		if o.OrderUID == "" {
			log.Printf("skip: missing order_uid")
			_ = h.Reader.CommitMessages(ctx, m)
			continue
		}
		if err := h.Repo.UpsertOrder(ctx, o); err != nil {
			log.Printf("db error: %v", err)
			// не коммитим, чтобы перечитать позже
			continue
		}
		if h.OnSet != nil {
			h.OnSet(o)
		}
		_ = h.Reader.CommitMessages(ctx, m)
	}
}
