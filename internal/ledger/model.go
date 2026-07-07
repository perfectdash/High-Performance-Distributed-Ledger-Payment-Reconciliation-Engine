package ledger

import "time"

type Account struct {
	ID        string    `json:"id"`
	Balance   int64     `json:"balance"` // balance in cents
	Currency  string    `json:"currency"`
	Version   int64     `json:"version"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Transaction struct {
	ID        string    `json:"id"`
	CreatedAt time.Time `json:"created_at"`
}

type Entry struct {
	ID            string    `json:"id"`
	TransactionID string    `json:"transaction_id"`
	AccountID     string    `json:"account_id"`
	Amount        int64     `json:"amount"` // negative for debit, positive for credit
	Direction     string    `json:"direction"`
	CreatedAt     time.Time `json:"created_at"`
}

type CreateAccountRequest struct {
	ID       string `json:"id"`
	Currency string `json:"currency"`
}

type EntryRequest struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"` // negative for debit, positive for credit
}

type TransactionRequest struct {
	ID      string         `json:"id"`
	Entries []EntryRequest `json:"entries"`
}
