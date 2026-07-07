package tests

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"ledger-reconciliation-engine/internal/ledger"
	"ledger-reconciliation-engine/internal/reconciliation"
)

func TestReconciliationAuditor(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	store := ledger.NewStore(db)
	service := ledger.NewLedgerService(store)
	ctx := context.Background()

	// 1. Create accounts
	_ = service.CreateAccount(ctx, "system:bank", "USD")
	_ = service.CreateAccount(ctx, "cust_1", "USD")

	// 2. Post a valid transaction
	txID := uuid.New().String()
	entries := []ledger.EntryRequest{
		{AccountID: "system:bank", Amount: -1000},
		{AccountID: "cust_1", Amount: 1000},
	}
	err := service.PostTransaction(ctx, txID, entries)
	if err != nil {
		t.Fatalf("failed to post transaction: %v", err)
	}

	// Mock Gateway Response
	externalTxs := []reconciliation.ExternalTx{
		{
			ID:        txID,
			AccountID: "cust_1",
			Amount:    1000,
			Currency:  "USD",
			Status:    "settled",
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/external-transactions" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(externalTxs)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	auditor := reconciliation.NewAuditor(db, server.URL)

	// Run Audit - should be clean
	_, discrepancies, err := auditor.RunAudit(ctx)
	if err != nil {
		t.Fatalf("audit run failed: %v", err)
	}
	if len(discrepancies) != 0 {
		t.Errorf("expected 0 discrepancies, got %d: %+v", len(discrepancies), discrepancies)
	}

	// 3. Inject internal database mismatch (modify accounts.balance directly bypassing safety constraints)
	_, err = db.Exec("UPDATE accounts SET balance = balance + 500 WHERE id = 'cust_1'")
	if err != nil {
		t.Fatalf("failed to update account balance directly: %v", err)
	}
	_, discrepancies, err = auditor.RunAudit(ctx)
	if err != nil {
		t.Fatalf("audit run failed: %v", err)
	}
	if len(discrepancies) != 1 || discrepancies[0].Type != "internal_balance_mismatch" {
		t.Errorf("expected internal balance mismatch discrepancy, got: %+v", discrepancies)
	}

	// Fix it back
	_, err = db.Exec("UPDATE accounts SET balance = balance - 500 WHERE id = 'cust_1'")
	if err != nil {
		t.Fatalf("failed to restore account balance: %v", err)
	}

	// 4. Inject external gateway mismatch: change amount on gateway
	externalTxs[0].Amount = 900 // gateway has 900, local has 1000
	_, discrepancies, err = auditor.RunAudit(ctx)
	if err != nil {
		t.Fatalf("audit run failed: %v", err)
	}
	if len(discrepancies) != 1 || discrepancies[0].Type != "amount_mismatch" {
		t.Errorf("expected amount mismatch discrepancy, got: %+v", discrepancies)
	}
}
