package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"ledger-reconciliation-engine/internal/config"
	"ledger-reconciliation-engine/internal/database"
	"ledger-reconciliation-engine/internal/idempotency"
	"ledger-reconciliation-engine/internal/ledger"
	"ledger-reconciliation-engine/internal/mockgateway"
	"ledger-reconciliation-engine/internal/reconciliation"
)

type Server struct {
	config        *config.Config
	ledgerService *ledger.LedgerService
	auditor       *reconciliation.Auditor
	db            *sqlDBWrapper // helper wrapper
}

type sqlDBWrapper struct {
	dbPath string
}

func main() {
	log.Println("Starting Ledger & Reconciliation Engine Service...")
	cfg := config.LoadConfig()

	// 1. Connect to Database
	db, err := database.Connect(cfg.DatabasePath)
	if err != nil {
		log.Fatalf("Fatal: Database connection failed: %v", err)
	}
	defer db.Close()

	// 2. Initialize Database Schema
	if err := database.InitSchema(db); err != nil {
		log.Fatalf("Fatal: Schema initialization failed: %v", err)
	}

	// 3. Initialize Services
	store := ledger.NewStore(db)
	ledgerService := ledger.NewLedgerService(store)
	auditor := reconciliation.NewAuditor(db, cfg.MockGatewayURL)
	idemMiddleware := idempotency.NewMiddleware(db)

	// 4. Start the Mock Payment Gateway in a background goroutine (Port 8081)
	mockGateway := mockgateway.NewGateway()
	gatewayRouter := chi.NewRouter()
	gatewayRouter.Use(middleware.Logger)
	gatewayRouter.Use(middleware.Recoverer)
	mockGateway.RegisterRoutes(gatewayRouter)

	go func() {
		log.Printf("Starting Mock External Gateway on port %s...", cfg.MockGatewayPort)
		if err := http.ListenAndServe(":"+cfg.MockGatewayPort, gatewayRouter); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("Mock Gateway error: %v", err)
		}
	}()

	// 5. Start Background Reconciliation Auditor Ticker
	go func() {
		log.Println("Starting background reconciliation auditor (30s interval)...")
		ticker := time.NewTicker(30 * time.Second)
		for {
			select {
			case <-ticker.C:
				runID, discrepancies, err := auditor.RunAudit(context.Background())
				if err != nil {
					log.Printf("[Background Reconciler] Audit run %s failed: %v", runID, err)
				} else if len(discrepancies) > 0 {
					log.Printf("[Background Reconciler] WARNING: Audit run %s completed with %d discrepancies!", runID, len(discrepancies))
				} else {
					log.Printf("[Background Reconciler] Audit run %s completed: CLEAN.", runID)
				}
			}
		}
	}()

	// 6. Setup Main Ledger API Routing (Port 8080)
	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(idemMiddleware.Handler) // Enforces idempotency on /transactions POSTs

	// Routes
	r.Post("/accounts", handleCreateAccount(ledgerService))
	r.Get("/accounts/{id}", handleGetAccount(ledgerService))
	r.Post("/transactions", handlePostTransaction(ledgerService))
	r.Post("/reconcile", handleManualReconciliation(auditor))

	log.Printf("Starting Ledger API Server on port %s...", cfg.ServerPort)
	if err := http.ListenAndServe(":"+cfg.ServerPort, r); err != nil {
		log.Fatalf("Ledger API Server failed: %v", err)
	}
}

func handleCreateAccount(service *ledger.LedgerService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ledger.CreateAccountRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
			return
		}

		if req.ID == "" || req.Currency == "" {
			http.Error(w, `{"error":"missing id or currency"}`, http.StatusBadRequest)
			return
		}

		err := service.CreateAccount(r.Context(), req.ID, req.Currency)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]string{"status": "account_created", "account_id": req.ID})
	}
}

func handleGetAccount(service *ledger.LedgerService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		accountID := chi.URLParam(r, "id")
		if accountID == "" {
			http.Error(w, `{"error":"missing account id"}`, http.StatusBadRequest)
			return
		}

		acc, err := service.GetAccount(r.Context(), accountID)
		w.Header().Set("Content-Type", "application/json")
		if errors.Is(err, ledger.ErrAccountNotFound) {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		} else if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(map[string]string{"error": "internal server error"})
			return
		}

		json.NewEncoder(w).Encode(acc)
	}
}

func handlePostTransaction(service *ledger.LedgerService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req ledger.TransactionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":"invalid transaction schema"}`))
			return
		}

		if req.ID == "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error":"transaction id is required"}`))
			return
		}

		err := service.PostTransaction(r.Context(), req.ID, req.Entries)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			switch {
			case errors.Is(err, ledger.ErrInsufficientBalance):
				w.WriteHeader(http.StatusUnprocessableEntity)
			case errors.Is(err, ledger.ErrTransactionImbalance):
				w.WriteHeader(http.StatusBadRequest)
			case errors.Is(err, ledger.ErrDuplicateTransaction):
				w.WriteHeader(http.StatusConflict)
			case errors.Is(err, ledger.ErrAccountNotFound):
				w.WriteHeader(http.StatusNotFound)
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
			json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "committed", "transaction_id": req.ID})
	}
}

func handleManualReconciliation(auditor *reconciliation.Auditor) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		runID, discrepancies, err := auditor.RunAudit(r.Context())
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(map[string]string{"error": fmt.Sprintf("reconciliation audit failed: %v", err)})
			return
		}

		status := "clean"
		if len(discrepancies) > 0 {
			status = "discrepancies_found"
		}

		json.NewEncoder(w).Encode(map[string]interface{}{
			"run_id":        runID,
			"status":        status,
			"discrepancies": discrepancies,
		})
	}
}
