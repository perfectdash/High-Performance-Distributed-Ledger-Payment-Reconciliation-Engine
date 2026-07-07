package idempotency

import (
	"bytes"
	"database/sql"
	"net/http"
	"strings"
)

type Middleware struct {
	db *sql.DB
}

func NewMiddleware(db *sql.DB) *Middleware {
	return &Middleware{db: db}
}

type responseWriterWrapper struct {
	http.ResponseWriter
	statusCode int
	body       *bytes.Buffer
}

func newResponseWriterWrapper(w http.ResponseWriter) *responseWriterWrapper {
	return &responseWriterWrapper{
		ResponseWriter: w,
		statusCode:     http.StatusOK,
		body:           &bytes.Buffer{},
	}
}

func (rw *responseWriterWrapper) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseWriterWrapper) Write(b []byte) (int, error) {
	rw.body.Write(b)
	return rw.ResponseWriter.Write(b)
}

func (m *Middleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Only apply to POST requests
		if r.Method != http.MethodPost {
			next.ServeHTTP(w, r)
			return
		}

		// Enforce only on transaction submission route
		if !strings.HasPrefix(r.URL.Path, "/transactions") {
			next.ServeHTTP(w, r)
			return
		}

		key := r.Header.Get("X-Idempotency-Key")
		if key == "" {
			http.Error(w, `{"error": "X-Idempotency-Key header is required for transaction submissions"}`, http.StatusBadRequest)
			return
		}

		ctx := r.Context()

		// Try to claim the key by inserting it with status 'processing'
		_, err := m.db.ExecContext(ctx, 
			`INSERT INTO idempotency_keys (key, status, created_at) VALUES (?, 'processing', CURRENT_TIMESTAMP)`, 
			key,
		)

		if err != nil {
			// Check if duplicate key (UNIQUE constraint violation)
			if strings.Contains(err.Error(), "UNIQUE constraint failed") {
				var status string
				var cachedCode sql.NullInt64
				var cachedBody sql.NullString

				err := m.db.QueryRowContext(ctx, 
					`SELECT status, response_code, response_body FROM idempotency_keys WHERE key = ?`, 
					key,
				).Scan(&status, &cachedCode, &cachedBody)

				if err != nil {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusInternalServerError)
					w.Write([]byte(`{"error": "Failed to look up idempotency key"}`))
					return
				}

				if status == "processing" {
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("Retry-After", "1")
					w.WriteHeader(http.StatusConflict)
					w.Write([]byte(`{"error": "A concurrent request is already processing this transaction key"}`))
					return
				}

				// Status is completed, replay the response
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Cache-Lookup", "HIT")
				
				code := http.StatusOK
				if cachedCode.Valid {
					code = int(cachedCode.Int64)
				}
				w.WriteHeader(code)
				if cachedBody.Valid {
					w.Write([]byte(cachedBody.String))
				}
				return
			}

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error": "Failed to claim idempotency key"}`))
			return
		}

		// Wrap response writer to capture output status and body
		wrapper := newResponseWriterWrapper(w)
		next.ServeHTTP(wrapper, r)

		// Update the idempotency record with results
		_, err = m.db.ExecContext(ctx, 
			`UPDATE idempotency_keys 
			 SET status = 'completed', response_code = ?, response_body = ? 
			 WHERE key = ?`,
			wrapper.statusCode, wrapper.body.String(), key,
		)
		if err != nil {
			// We don't crash the request since the ledger change is committed
			// Just write log info or warnings (can happen if DB fails briefly)
		}
	})
}
