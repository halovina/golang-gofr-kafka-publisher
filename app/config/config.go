package config

import (
	"log"
	"os"

	"github.com/joho/godotenv"
)

type Config struct {
	KafkaBroker string
	KafkaTopic  string
}

func LoadConfig() *Config {
	err := godotenv.Load()
	if err != nil {
		log.Fatalf("Error loading .env file: %v", err)
	}
	return &Config{
		KafkaBroker: os.Getenv("KAFKA_BROKER_ADDRESS"),
		KafkaTopic:  os.Getenv("KAFKA_TOPIC"),
	}
}
