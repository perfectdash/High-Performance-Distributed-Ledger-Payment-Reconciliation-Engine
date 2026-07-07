package ledger

import (
	"hash/fnv"
	"sort"
	"sync"
)

type LockPool struct {
	shards []*sync.Mutex
}

func NewLockPool(size int) *LockPool {
	shards := make([]*sync.Mutex, size)
	for i := 0; i < size; i++ {
		shards[i] = &sync.Mutex{}
	}
	return &LockPool{shards: shards}
}

func (lp *LockPool) getShardIndex(accountID string) int {
	h := fnv.New32a()
	h.Write([]byte(accountID))
	return int(h.Sum32() % uint32(len(lp.shards)))
}

// LockAccounts locks all shards mapped to the given account IDs.
// It avoids deadlocks by sorting the lock indices, and avoids self-deadlock
// by deduplicating shard indices (since multiple account IDs can map to the same shard).
func (lp *LockPool) LockAccounts(accountIDs []string) func() {
	if len(accountIDs) == 0 {
		return func() {}
	}

	// 1. Map to shard indices and deduplicate
	indexMap := make(map[int]bool)
	for _, id := range accountIDs {
		indexMap[lp.getShardIndex(id)] = true
	}

	// 2. Sort the unique indices to prevent deadlocks
	sortedIndices := make([]int, 0, len(indexMap))
	for idx := range indexMap {
		sortedIndices = append(sortedIndices, idx)
	}
	sort.Ints(sortedIndices)

	// 3. Lock each unique shard in order
	for _, idx := range sortedIndices {
		lp.shards[idx].Lock()
	}

	// 4. Return an unlock closure that unlocks in reverse order
	return func() {
		for i := len(sortedIndices) - 1; i >= 0; i-- {
			idx := sortedIndices[i]
			lp.shards[idx].Unlock()
		}
	}
}
