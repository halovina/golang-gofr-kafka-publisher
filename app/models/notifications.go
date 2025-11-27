package models

// NotificationRequest mewakili payload yang diterima dari Klien HTTP
type NotificationRequest struct {
	UserID string `json:"user_id" validate:"required"`
	Title  string `json:"title" validate:"required"`
	Body   string `json:"body" validate:"required"`
}

// KafkaMessage mewakili payload yang dipublikasikan ke Kafka
type KafkaMessage struct {
	UserID string `json:"user_id"`
	Title  string `json:"title"`
	Body   string `json:"body"`
	// Field tambahan lainnya dapat ditambahkan di sini (misalnya, timestamp)
}

type Response struct {
	Message string `json:"message"`
}
