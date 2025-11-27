package main

import (
	"fmt"
	"net/http"

	"github.com/halovina/golang-gofr-kafka-publisher/app/config"
	kafkaproducer "github.com/halovina/golang-gofr-kafka-publisher/app/kafka_producer"
	"github.com/halovina/golang-gofr-kafka-publisher/app/models"
	"gofr.dev/pkg/gofr"
)

type CustomError struct {
	Message string
	Code    int
}

func (e *CustomError) Error() string {
	return fmt.Sprintf("Custom Error: %s (Code: %d)", e.Message, e.Code)
}

func main() {
	app := gofr.New()

	conf := config.LoadConfig()
	producer := kafkaproducer.New(conf)

	// Endpoint untuk menerima permintaan notifikasi
	app.POST("/notify", func(c *gofr.Context) (interface{}, error) {
		var req models.NotificationRequest
		if err := c.Bind(&req); err != nil {
			return nil, &CustomError{Message: "Invalid request payload", Code: http.StatusBadRequest}
		}

		// (Langkah 2) Publikasi Pesan ke Kafka
		kafkaMsg := models.KafkaMessage(req)

		if err := producer.PublishNotification(c, kafkaMsg); err != nil {
			// Jika gagal publikasi, berikan respons 500 (Internal Server Error)
			// Namun, Publisher sudah berhasil menerima request dari Klien,
			// sehingga pemisahan tanggung jawab tercapai.
			return nil, &CustomError{Message: "Failed to publish notification", Code: http.StatusInternalServerError}
		}

		return models.Response{Message: "Notification request accepted and queued"}, nil
	})

	app.Run()
}
