package mockgateway

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
)

type ExternalTx struct {
	ID        string    `json:"id"`
	AccountID string    `json:"account_id"`
	Amount    int64     `json:"amount"` // positive/negative cents
	Currency  string    `json:"currency"`
	Status    string    `json:"status"` // "settled", "failed"
	CreatedAt time.Time `json:"created_at"`
}

type Gateway struct {
	mu           sync.RWMutex
	transactions map[string]ExternalTx
}

func NewGateway() *Gateway {
	return &Gateway{
		transactions: make(map[string]ExternalTx),
	}
}

func (g *Gateway) RegisterRoutes(r chi.Router) {
	r.Post("/external-transactions", g.createTx)
	r.Get("/external-transactions", g.listTxs)
	r.Post("/inject-discrepancy", g.injectDiscrepancy)
	r.Post("/clear", g.clearTxs)
}

func (g *Gateway) createTx(w http.ResponseWriter, r *http.Request) {
	var tx ExternalTx
	if err := json.NewDecoder(r.Body).Decode(&tx); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if tx.ID == "" {
		http.Error(w, "missing transaction ID", http.StatusBadRequest)
		return
	}

	if tx.CreatedAt.IsZero() {
		tx.CreatedAt = time.Now()
	}
	if tx.Status == "" {
		tx.Status = "settled"
	}

	g.mu.Lock()
	g.transactions[tx.ID] = tx
	g.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(tx)
}

func (g *Gateway) listTxs(w http.ResponseWriter, r *http.Request) {
	g.mu.RLock()
	txs := make([]ExternalTx, 0, len(g.transactions))
	for _, tx := range g.transactions {
		txs = append(txs, tx)
	}
	g.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(txs)
}

// injectDiscrepancy allows testing the reconciler by modifying a transaction or forcing a discrepancy
func (g *Gateway) injectDiscrepancy(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ID     string `json:"id"`
		Amount int64  `json:"amount"` // modified amount
		Delete bool   `json:"delete"` // if true, delete transaction to simulate missing external record
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	tx, exists := g.transactions[body.ID]
	if !exists && !body.Delete {
		http.Error(w, "transaction not found on gateway", http.StatusNotFound)
		return
	}

	if body.Delete {
		delete(g.transactions, body.ID)
	} else {
		tx.Amount = body.Amount
		g.transactions[body.ID] = tx
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"discrepancy_injected"}`))
}

func (g *Gateway) clearTxs(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	g.transactions = make(map[string]ExternalTx)
	g.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}
