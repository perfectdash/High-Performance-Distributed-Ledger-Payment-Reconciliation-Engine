package ledger

import (
	"context"
	"log"
	"math/rand"
	"time"
)

type LedgerService struct {
	store      *Store
	lockPool   *LockPool
	maxRetries int
}

func NewLedgerService(store *Store) *LedgerService {
	return &LedgerService{
		store:      store,
		lockPool:   NewLockPool(1024), // 1024 shards for low collision rate
		maxRetries: 5,                 // Max retries on OCC collision
	}
}

func (s *LedgerService) CreateAccount(ctx context.Context, id string, currency string) error {
	return s.store.CreateAccount(ctx, id, currency)
}

func (s *LedgerService) GetAccount(ctx context.Context, id string) (*Account, error) {
	return s.store.GetAccount(ctx, id)
}

func (s *LedgerService) PostTransaction(ctx context.Context, txID string, entries []EntryRequest) error {
	if len(entries) == 0 {
		return ErrTransactionImbalance
	}

	// 1. Gather account IDs to lock
	accountIDs := make([]string, len(entries))
	for i, entry := range entries {
		accountIDs[i] = entry.AccountID
	}

	// 2. Lock accounts in sorted shard order to prevent deadlocks and serialize mutations in memory.
	unlock := s.lockPool.LockAccounts(accountIDs)
	defer unlock()

	// 3. Execute with Optimistic Concurrency Control (OCC) retry logic
	var err error
	baseDelay := 10 * time.Millisecond

	for attempt := 0; attempt <= s.maxRetries; attempt++ {
		err = s.store.ExecuteTransaction(ctx, txID, entries)
		if err == nil {
			return nil
		}

		if err == ErrVersionConflict {
			if attempt == s.maxRetries {
				break
			}
			// Exponential backoff with jitter
			sleepTime := baseDelay*time.Duration(1<<attempt) + time.Duration(rand.Int63n(int64(baseDelay)))
			log.Printf("[OCC Conflict] Transaction %s hit conflict. Retrying %d/%d in %v...", txID, attempt+1, s.maxRetries, sleepTime)
			
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(sleepTime):
			}
			continue
		}

		// Exit early on business validation errors (insufficient balance, imbalance, etc.)
		return err
	}

	return err
}
