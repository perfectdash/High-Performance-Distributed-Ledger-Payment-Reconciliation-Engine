package config

import (
	"os"
)

type Config struct {
	ServerPort       string
	DatabasePath     string
	MockGatewayPort  string
	MockGatewayURL   string
}

func LoadConfig() *Config {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	dbPath := os.Getenv("DATABASE_PATH")
	if dbPath == "" {
		dbPath = "ledger.db"
	}

	gatewayPort := os.Getenv("MOCK_GATEWAY_PORT")
	if gatewayPort == "" {
		gatewayPort = "8081"
	}

	gatewayURL := os.Getenv("MOCK_GATEWAY_URL")
	if gatewayURL == "" {
		gatewayURL = "http://localhost:8081"
	}

	return &Config{
		ServerPort:      port,
		DatabasePath:    dbPath,
		MockGatewayPort: gatewayPort,
		MockGatewayURL:  gatewayURL,
	}
}
