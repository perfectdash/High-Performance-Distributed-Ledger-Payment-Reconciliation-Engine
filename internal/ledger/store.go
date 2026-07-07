package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

var (
	ErrAccountNotFound      = errors.New("account not found")
	ErrInsufficientBalance  = errors.New("insufficient balance")
	ErrTransactionImbalance = errors.New("transaction entry amounts do not balance to zero")
	ErrVersionConflict      = errors.New("version conflict (optimistic concurrency)")
	ErrDuplicateTransaction = errors.New("duplicate transaction ID")
	ErrInvalidAmount        = errors.New("entry amount cannot be zero")
)

type Store struct {
	db *sql.DB
}

func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) CreateAccount(ctx context.Context, id string, currency string) error {
	query := `INSERT INTO accounts (id, balance, currency, version, created_at, updated_at) 
	          VALUES (?, 0, ?, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`
	_, err := s.db.ExecContext(ctx, query, id, strings.ToUpper(currency))
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint failed") {
			return fmt.Errorf("account already exists: %s", id)
		}
		return err
	}
	return nil
}

func (s *Store) GetAccount(ctx context.Context, id string) (*Account, error) {
	query := `SELECT id, balance, currency, version, created_at, updated_at FROM accounts WHERE id = ?`
	row := s.db.QueryRowContext(ctx, query, id)

	var acc Account
	var createdStr, updatedStr string
	err := row.Scan(&acc.ID, &acc.Balance, &acc.Currency, &acc.Version, &createdStr, &updatedStr)
	if err == sql.ErrNoRows {
		return nil, ErrAccountNotFound
	} else if err != nil {
		return nil, err
	}

	acc.CreatedAt, _ = time.Parse("2006-01-02 15:04:05", createdStr)
	acc.UpdatedAt, _ = time.Parse("2006-01-02 15:04:05", updatedStr)
	return &acc, nil
}

// GetAccountTx fetches account details within an active database transaction.
func (s *Store) GetAccountTx(ctx context.Context, tx *sql.Tx, id string) (*Account, error) {
	query := `SELECT id, balance, currency, version FROM accounts WHERE id = ?`
	row := tx.QueryRowContext(ctx, query, id)

	var acc Account
	err := row.Scan(&acc.ID, &acc.Balance, &acc.Currency, &acc.Version)
	if err == sql.ErrNoRows {
		return nil, ErrAccountNotFound
	} else if err != nil {
		return nil, err
	}
	return &acc, nil
}

// ExecuteTransaction runs the transaction logic inside an ACID database transaction.
func (s *Store) ExecuteTransaction(ctx context.Context, txID string, entries []EntryRequest) error {
	// 1. Verify conservation of value (Sum of entries must equal 0)
	var sum int64
	for _, entry := range entries {
		if entry.Amount == 0 {
			return ErrInvalidAmount
		}
		sum += entry.Amount
	}
	if sum != 0 {
		return ErrTransactionImbalance
	}

	// Begin SQL transaction
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("failed to begin sql transaction: %w", err)
	}
	defer tx.Rollback()

	// 2. Insert the Transaction record
	_, err = tx.ExecContext(ctx, `INSERT INTO transactions (id, created_at) VALUES (?, CURRENT_TIMESTAMP)`, txID)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint failed") {
			return ErrDuplicateTransaction
		}
		return fmt.Errorf("failed to insert transaction record: %w", err)
	}

	// Cache read accounts to avoid redundant DB calls and ensure consistency
	accountCache := make(map[string]*Account)

	// 3. Process entries
	for _, entry := range entries {
		acc, ok := accountCache[entry.AccountID]
		if !ok {
			acc, err = s.GetAccountTx(ctx, tx, entry.AccountID)
			if err != nil {
				return fmt.Errorf("account %s read error: %w", entry.AccountID, err)
			}
			accountCache[entry.AccountID] = acc
		}

		// Calculate new balance
		newBalance := acc.Balance + entry.Amount

		// Rule: Non-system accounts cannot have negative balances (overdraft protection).
		// System accounts (e.g. starting with "system:" or "sys_") can carry negative balances representing reserves.
		isSystemAccount := strings.HasPrefix(acc.ID, "system:") || strings.HasPrefix(acc.ID, "sys_")
		if newBalance < 0 && !isSystemAccount {
			return fmt.Errorf("%w for account %s (balance: %d, attempt debit: %d)", ErrInsufficientBalance, acc.ID, acc.Balance, -entry.Amount)
		}

		direction := "credit"
		if entry.Amount < 0 {
			direction = "debit"
		}

		// Insert Entry
		entryID := uuid.New().String()
		_, err = tx.ExecContext(ctx, 
			`INSERT INTO entries (id, transaction_id, account_id, amount, direction, created_at) VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)`,
			entryID, txID, entry.AccountID, entry.Amount, direction,
		)
		if err != nil {
			return fmt.Errorf("failed to insert entry for %s: %w", entry.AccountID, err)
		}

		// Update Account balance using Optimistic Concurrency Control (OCC)
		res, err := tx.ExecContext(ctx,
			`UPDATE accounts 
			 SET balance = ?, version = version + 1, updated_at = CURRENT_TIMESTAMP
			 WHERE id = ? AND version = ?`,
			newBalance, acc.ID, acc.Version,
		)
		if err != nil {
			return fmt.Errorf("failed to update balance for %s: %w", acc.ID, err)
		}

		rowsAffected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if rowsAffected == 0 {
			// This means someone else updated the account between our read and write!
			// We trigger ErrVersionConflict to bubble up for a retry.
			return ErrVersionConflict
		}

		// Update the cached value in case there are multiple entries for the same account in the same tx
		acc.Balance = newBalance
		acc.Version++
	}

	// Commit transaction
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit ledger transaction: %w", err)
	}

	return nil
}
