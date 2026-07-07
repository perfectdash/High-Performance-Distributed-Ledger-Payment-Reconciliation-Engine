package reconciliation

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
)

type Auditor struct {
	db         *sql.DB
	gatewayURL string
	client     *http.Client
}

func NewAuditor(db *sql.DB, gatewayURL string) *Auditor {
	return &Auditor{
		db:         db,
		gatewayURL: gatewayURL,
		client:     &http.Client{Timeout: 5 * time.Second},
	}
}

type ExternalTx struct {
	ID        string    `json:"id"`
	AccountID string    `json:"account_id"`
	Amount    int64     `json:"amount"`
	Currency  string    `json:"currency"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type Discrepancy struct {
	Type          string `json:"type"` // "internal_balance_mismatch", "missing_local_transaction", "amount_mismatch"
	AccountID     string `json:"account_id,omitempty"`
	TransactionID string `json:"transaction_id,omitempty"`
	Expected      int64  `json:"expected"`
	Actual        int64  `json:"actual"`
}

func (a *Auditor) RunAudit(ctx context.Context) (string, []Discrepancy, error) {
	runID := uuid.New().String()
	log.Printf("[Audit Run %s] Starting reconciliation audit...", runID)

	var discrepancies []Discrepancy

	// 1. Internal Audit: Compare accounts.balance == SUM(entries.amount)
	rows, err := a.db.QueryContext(ctx, 
		`SELECT a.id, a.balance, COALESCE(SUM(e.amount), 0) 
		 FROM accounts a 
		 LEFT JOIN entries e ON a.id = e.account_id 
		 GROUP BY a.id`,
	)
	if err != nil {
		return runID, nil, fmt.Errorf("internal audit failed to query accounts: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var accountID string
		var balance, sum int64
		if err := rows.Scan(&accountID, &balance, &sum); err != nil {
			return runID, nil, err
		}
		if balance != sum {
			disc := Discrepancy{
				Type:      "internal_balance_mismatch",
				AccountID: accountID,
				Expected:  sum,
				Actual:    balance,
			}
			discrepancies = append(discrepancies, disc)
			log.Printf("[Audit Run %s] WARNING: Internal balance discrepancy for account %s! Cached balance: %d, Sum of entries: %d", runID, accountID, balance, sum)
		}
	}

	// 2. External Audit: Pull transactions from external gateway and reconcile
	resp, err := a.client.Get(a.gatewayURL + "/external-transactions")
	if err != nil {
		log.Printf("[Audit Run %s] Skipping external audit: failed to fetch from gateway: %v", runID, err)
	} else {
		defer resp.Body.Close()
		bodyBytes, err := io.ReadAll(resp.Body)
		if err == nil {
			var extTxs []ExternalTx
			if err := json.Unmarshal(bodyBytes, &extTxs); err == nil {
				for _, extTx := range extTxs {
					// Query local transaction entry for this account and transaction ID
					var localAmount int64
					err := a.db.QueryRowContext(ctx, 
						`SELECT amount FROM entries WHERE transaction_id = ? AND account_id = ?`,
						extTx.ID, extTx.AccountID,
					).Scan(&localAmount)

					if err == sql.ErrNoRows {
						disc := Discrepancy{
							Type:          "missing_local_transaction",
							AccountID:     extTx.AccountID,
							TransactionID: extTx.ID,
							Expected:      extTx.Amount,
							Actual:        0,
						}
						discrepancies = append(discrepancies, disc)
						log.Printf("[Audit Run %s] WARNING: Missing local transaction for external tx %s on account %s!", runID, extTx.ID, extTx.AccountID)
					} else if err != nil {
						log.Printf("[Audit Run %s] Error querying database for local entries: %v", runID, err)
					} else {
						// Compare amounts
						if localAmount != extTx.Amount {
							disc := Discrepancy{
								Type:          "amount_mismatch",
								AccountID:     extTx.AccountID,
								TransactionID: extTx.ID,
								Expected:      extTx.Amount,
								Actual:        localAmount,
							}
							discrepancies = append(discrepancies, disc)
							log.Printf("[Audit Run %s] WARNING: Amount mismatch for tx %s on account %s! External: %d, Local: %d", runID, extTx.ID, extTx.AccountID, extTx.Amount, localAmount)
						}
					}
				}
			} else {
				log.Printf("[Audit Run %s] Error parsing external transactions: %v", runID, err)
			}
		}
	}

	// 3. Save reconciliation run result
	status := "clean"
	if len(discrepancies) > 0 {
		status = "discrepancies_found"
	}

	discBytes, _ := json.Marshal(discrepancies)
	details := string(discBytes)

	_, err = a.db.ExecContext(ctx,
		`INSERT INTO reconciliation_logs (id, run_id, status, details, created_at) VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)`,
		uuid.New().String(), runID, status, details,
	)
	if err != nil {
		return runID, discrepancies, fmt.Errorf("failed to save reconciliation log: %w", err)
	}

	log.Printf("[Audit Run %s] Completed. Status: %s. Discrepancies found: %d", runID, status, len(discrepancies))
	return runID, discrepancies, nil
}
