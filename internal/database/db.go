package database

import (
	"database/sql"
	"fmt"
	"log"

	_ "modernc.org/sqlite"
)

func Connect(dbPath string) (*sql.DB, error) {
	// DSN parameters for pure-Go sqlite (modernc.org/sqlite)
	// We enable WAL mode, foreign keys, synchronous NORMAL, and a busy timeout.
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open sqlite database: %w", err)
	}

	// Verify connection
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	log.Printf("Successfully connected to SQLite database at: %s (WAL mode enabled)", dbPath)
	return db, nil
}

func InitSchema(db *sql.DB) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS accounts (
			id TEXT PRIMARY KEY,
			balance INTEGER NOT NULL DEFAULT 0,
			currency TEXT NOT NULL DEFAULT 'USD',
			version INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,

		`CREATE TABLE IF NOT EXISTS transactions (
			id TEXT PRIMARY KEY,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,

		`CREATE TABLE IF NOT EXISTS entries (
			id TEXT PRIMARY KEY,
			transaction_id TEXT NOT NULL,
			account_id TEXT NOT NULL,
			amount INTEGER NOT NULL,
			direction TEXT NOT NULL CHECK(direction IN ('debit', 'credit')),
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			FOREIGN KEY(transaction_id) REFERENCES transactions(id),
			FOREIGN KEY(account_id) REFERENCES accounts(id)
		);`,

		`CREATE TABLE IF NOT EXISTS idempotency_keys (
			key TEXT PRIMARY KEY,
			status TEXT NOT NULL CHECK(status IN ('processing', 'completed')),
			response_code INTEGER,
			response_body TEXT,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,

		`CREATE TABLE IF NOT EXISTS reconciliation_logs (
			id TEXT PRIMARY KEY,
			run_id TEXT NOT NULL,
			status TEXT NOT NULL CHECK(status IN ('clean', 'discrepancies_found')),
			details TEXT,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,

		// Index creations for speed
		`CREATE INDEX IF NOT EXISTS idx_entries_transaction_id ON entries(transaction_id);`,
		`CREATE INDEX IF NOT EXISTS idx_entries_account_id ON entries(account_id);`,
	}

	for idx, q := range queries {
		if _, err := db.Exec(q); err != nil {
			return fmt.Errorf("failed executing schema query %d: %w", idx, err)
		}
	}

	log.Println("Database schema successfully initialized.")
	return nil
}
