package kafkaproducer

import (
	"encoding/json"
	"log"

	"github.com/halovina/golang-gofr-kafka-publisher/app/config"
	"github.com/halovina/golang-gofr-kafka-publisher/app/models"
	"github.com/segmentio/kafka-go"
	"gofr.dev/pkg/gofr"
)

// Producer menyediakan antarmuka untuk mempublikasikan pesan ke Kafka
type Producer struct {
	writer *kafka.Writer
}

func New(conf *config.Config) *Producer {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(conf.KafkaBroker),
		Topic:    conf.KafkaTopic,
		Balancer: &kafka.LeastBytes{},
	}
	log.Printf("Kafka Producer untuk topic '%s' siap", conf.KafkaTopic)
	return &Producer{writer: writer}
}

func (p *Producer) PublishNotification(ctx *gofr.Context, msg models.KafkaMessage) error {
	// Marshaling pesan ke JSON
	value, err := json.Marshal(msg)
	if err != nil {
		ctx.Logger.Errorf("Gagal marshalling pesan: %v", err)
		return err
	}

	// Mempublikasikan pesan
	err = p.writer.WriteMessages(ctx.Context,
		kafka.Message{
			// Menggunakan UserID sebagai Key untuk partisi yang sama (opsional)
			Key:   []byte(msg.UserID),
			Value: value,
		},
	)

	if err != nil {
		ctx.Logger.Errorf("Gagal mempublikasikan pesan ke Kafka: %v", err)
		return err
	}

	ctx.Logger.Infof("Pesan dipublikasikan: %+v", msg)
	return nil
}
