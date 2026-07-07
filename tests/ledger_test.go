package tests

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"ledger-reconciliation-engine/internal/database"
	"ledger-reconciliation-engine/internal/idempotency"
	"ledger-reconciliation-engine/internal/ledger"
)

const testDBPath = "test_ledger.db"

func setupTestDB(t *testing.T) (*sql.DB, func()) {
	t.Helper()
	// Remove old test db
	os.Remove(testDBPath)
	os.Remove(testDBPath + "-wal")
	os.Remove(testDBPath + "-shm")

	db, err := database.Connect(testDBPath)
	if err != nil {
		t.Fatalf("failed to connect to test db: %v", err)
	}

	err = database.InitSchema(db)
	if err != nil {
		db.Close()
		t.Fatalf("failed to init schema: %v", err)
	}

	cleanup := func() {
		db.Close()
		os.Remove(testDBPath)
		os.Remove(testDBPath + "-wal")
		os.Remove(testDBPath + "-shm")
	}

	return db, cleanup
}

func TestAccountCreationAndBalance(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	store := ledger.NewStore(db)
	ctx := context.Background()

	// 1. Create system account
	err := store.CreateAccount(ctx, "system:bank", "USD")
	if err != nil {
		t.Fatalf("failed to create system account: %v", err)
	}

	// 2. Create customer account
	err = store.CreateAccount(ctx, "cust_1", "USD")
	if err != nil {
		t.Fatalf("failed to create customer account: %v", err)
	}

	// 3. Verify they exist
	acc, err := store.GetAccount(ctx, "cust_1")
	if err != nil {
		t.Fatalf("failed to get account: %v", err)
	}
	if acc.Balance != 0 {
		t.Errorf("expected balance 0, got %d", acc.Balance)
	}
	if acc.Currency != "USD" {
		t.Errorf("expected currency USD, got %s", acc.Currency)
	}
}

func TestACIDTransactions(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	store := ledger.NewStore(db)
	service := ledger.NewLedgerService(store)
	ctx := context.Background()

	_ = service.CreateAccount(ctx, "system:reserve", "USD")
	_ = service.CreateAccount(ctx, "cust_1", "USD")
	_ = service.CreateAccount(ctx, "cust_2", "USD")

	// 1. Fund cust_1 from system reserve ($100.00 = 10000 cents)
	txID1 := uuid.New().String()
	entries1 := []ledger.EntryRequest{
		{AccountID: "system:reserve", Amount: -10000},
		{AccountID: "cust_1", Amount: 10000},
	}
	err := service.PostTransaction(ctx, txID1, entries1)
	if err != nil {
		t.Fatalf("funding transaction failed: %v", err)
	}

	// Verify balances
	acc1, _ := service.GetAccount(ctx, "cust_1")
	if acc1.Balance != 10000 {
		t.Errorf("expected balance 10000, got %d", acc1.Balance)
	}

	// 2. Test balance conservation: transaction that doesn't sum to 0 must fail
	txID2 := uuid.New().String()
	entries2 := []ledger.EntryRequest{
		{AccountID: "cust_1", Amount: -500},
		{AccountID: "cust_2", Amount: 499}, // Imbalanced by 1 cent
	}
	err = service.PostTransaction(ctx, txID2, entries2)
	if err == nil {
		t.Error("expected transaction to fail due to imbalance, but it succeeded")
	}

	// 3. Test overdraft protection: cust_2 has 0 balance, debiting $10 should fail
	txID3 := uuid.New().String()
	entries3 := []ledger.EntryRequest{
		{AccountID: "cust_2", Amount: -1000},
		{AccountID: "cust_1", Amount: 1000},
	}
	err = service.PostTransaction(ctx, txID3, entries3)
	if err == nil {
		t.Error("expected transaction to fail due to insufficient balance, but it succeeded")
	}
}

func TestIdempotency(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	store := ledger.NewStore(db)
	service := ledger.NewLedgerService(store)
	idemMiddleware := idempotency.NewMiddleware(db)

	ctx := context.Background()
	_ = service.CreateAccount(ctx, "system:bank", "USD")
	_ = service.CreateAccount(ctx, "cust_1", "USD")

	// Set up router with middleware
	r := chi.NewRouter()
	r.Use(idemMiddleware.Handler)
	r.Post("/transactions", func(w http.ResponseWriter, r *http.Request) {
		var req ledger.TransactionRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		err := service.PostTransaction(r.Context(), req.ID, req.Entries)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(err.Error()))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"committed"}`))
	})

	txReq := ledger.TransactionRequest{
		ID: uuid.New().String(),
		Entries: []ledger.EntryRequest{
			{AccountID: "system:bank", Amount: -500},
			{AccountID: "cust_1", Amount: 500},
		},
	}
	body, _ := json.Marshal(txReq)

	// Send request 1
	req1 := httptest.NewRequest("POST", "/transactions", bytes.NewBuffer(body))
	req1.Header.Set("X-Idempotency-Key", "test-key-1")
	req1.Header.Set("Content-Type", "application/json")
	rec1 := httptest.NewRecorder()
	r.ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusOK {
		t.Fatalf("first request failed: status %d, body %s", rec1.Code, rec1.Body.String())
	}

	// Send duplicate request (same key)
	req2 := httptest.NewRequest("POST", "/transactions", bytes.NewBuffer(body))
	req2.Header.Set("X-Idempotency-Key", "test-key-1")
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	r.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("second request failed: status %d, body %s", rec2.Code, rec2.Body.String())
	}
	if rec2.Header().Get("X-Cache-Lookup") != "HIT" {
		t.Error("expected X-Cache-Lookup: HIT header on duplicated request")
	}

	// Double-check customer balance: should only be $5 (500 cents), not $10 (1000 cents)
	acc, _ := service.GetAccount(ctx, "cust_1")
	if acc.Balance != 500 {
		t.Errorf("idempotency failed, transaction executed twice. expected balance 500, got %d", acc.Balance)
	}
}

func TestConcurrencyAndOCC(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	store := ledger.NewStore(db)
	service := ledger.NewLedgerService(store)
	ctx := context.Background()

	_ = service.CreateAccount(ctx, "system:vault", "USD")
	_ = service.CreateAccount(ctx, "cust_target", "USD")
	_ = service.CreateAccount(ctx, "system:reserve_dummy", "USD")

	// Inject initial funds to vault
	err := service.PostTransaction(ctx, uuid.New().String(), []ledger.EntryRequest{
		{AccountID: "system:vault", Amount: 100000},
		{AccountID: "system:reserve_dummy", Amount: -100000},
	})
	if err != nil {
		t.Fatalf("failed to inject initial funds to vault: %v", err)
	}

	// Concurrent workers updating target account balance
	const numWorkers = 50
	var wg sync.WaitGroup
	wg.Add(numWorkers)

	for i := 0; i < numWorkers; i++ {
		go func(workerID int) {
			defer wg.Done()
			txID := fmt.Sprintf("tx-concurrent-%d", workerID)
			entries := []ledger.EntryRequest{
				{AccountID: "system:vault", Amount: -10},
				{AccountID: "cust_target", Amount: 10},
			}
			// Attempt to post transaction
			err := service.PostTransaction(context.Background(), txID, entries)
			if err != nil {
				t.Errorf("worker %d failed transaction: %v", workerID, err)
			}
		}(i)
	}

	wg.Wait()

	// Target account balance should be exactly 10 * numWorkers = 500 cents
	acc, err := service.GetAccount(ctx, "cust_target")
	if err != nil {
		t.Fatalf("failed to retrieve target account: %v", err)
	}

	expectedBalance := int64(10 * numWorkers)
	if acc.Balance != expectedBalance {
		t.Errorf("concurrency balance leakage detected! expected balance %d, got %d", expectedBalance, acc.Balance)
	}
}
