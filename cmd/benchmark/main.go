package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

type EntryRequest struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
}

type TransactionRequest struct {
	ID      string         `json:"id"`
	Entries []EntryRequest `json:"entries"`
}

const (
	apiURL       = "http://localhost:8080"
	numWorkers   = 20
	reqsPerWorker = 50
)

func main() {
	log.Println("Starting Ledger Engine performance stress test/benchmark...")

	// 1. Setup accounts via HTTP
	err := createAccount("sys_bench", "USD")
	if err != nil {
		log.Printf("Warning: sys_bench account creation: %v (might already exist)", err)
	}
	err = createAccount("cust_bench", "USD")
	if err != nil {
		log.Printf("Warning: cust_bench account creation: %v (might already exist)", err)
	}

	log.Printf("Spawning %d concurrent workers sending %d requests each...", numWorkers, reqsPerWorker)

	var wg sync.WaitGroup
	var successCount int64
	var failCount int64

	startTime := time.Now()

	wg.Add(numWorkers)
	for i := 0; i < numWorkers; i++ {
		go func(workerID int) {
			defer wg.Done()
			client := &http.Client{Timeout: 5 * time.Second}

			for j := 0; j < reqsPerWorker; j++ {
				txID := uuid.New().String()
				idemKey := uuid.New().String()

				reqBody := TransactionRequest{
					ID: txID,
					Entries: []EntryRequest{
						{AccountID: "sys_bench", Amount: -10}, // sys_bench debited 10 cents
						{AccountID: "cust_bench", Amount: 10},  // cust_bench credited 10 cents
					},
				}
				jsonBytes, _ := json.Marshal(reqBody)

				req, err := http.NewRequest("POST", apiURL+"/transactions", bytes.NewBuffer(jsonBytes))
				if err != nil {
					atomic.AddInt64(&failCount, 1)
					continue
				}

				req.Header.Set("X-Idempotency-Key", idemKey)
				req.Header.Set("Content-Type", "application/json")

				resp, err := client.Do(req)
				if err != nil {
					atomic.AddInt64(&failCount, 1)
					continue
				}
				resp.Body.Close()

				if resp.StatusCode == http.StatusOK {
					atomic.AddInt64(&successCount, 1)
				} else {
					atomic.AddInt64(&failCount, 1)
				}
			}
		}(i)
	}

	wg.Wait()
	duration := time.Since(startTime)

	totalReqs := successCount + failCount
	rps := float64(totalReqs) / duration.Seconds()

	fmt.Println("\n================ Benchmark Results ================")
	fmt.Printf("Duration:         %v\n", duration)
	fmt.Printf("Total Requests:   %d\n", totalReqs)
	fmt.Printf("Successes:        %d\n", successCount)
	fmt.Printf("Failures:         %d\n", failCount)
	fmt.Printf("Throughput (RPS): %.2f reqs/sec\n", rps)
	fmt.Println("===================================================")

	// 2. Verify balances after benchmark
	verifyBalances(successCount)
}

func createAccount(id, currency string) error {
	body := map[string]string{"id": id, "currency": currency}
	jsonBytes, _ := json.Marshal(body)

	resp, err := http.Post(apiURL+"/accounts", "application/json", bytes.NewBuffer(jsonBytes))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusConflict {
		return fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}
	return nil
}

func verifyBalances(expectedSuccessCount int64) {
	client := &http.Client{Timeout: 5 * time.Second}

	resp, err := client.Get(apiURL + "/accounts/cust_bench")
	if err != nil {
		log.Printf("Verification error: failed to fetch customer account: %v", err)
		return
	}
	defer resp.Body.Close()

	var custAcc struct {
		Balance int64 `json:"balance"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&custAcc)

	resp2, err := client.Get(apiURL + "/accounts/sys_bench")
	if err != nil {
		log.Printf("Verification error: failed to fetch system account: %v", err)
		return
	}
	defer resp2.Body.Close()

	var sysAcc struct {
		Balance int64 `json:"balance"`
	}
	_ = json.NewDecoder(resp2.Body).Decode(&sysAcc)

	expectedCustBalance := expectedSuccessCount * 10
	expectedSysBalance := -expectedSuccessCount * 10

	fmt.Println("\n============ Financial Reconciliation ============")
	fmt.Printf("Customer Bench Balance: %d cents (Expected: %d)\n", custAcc.Balance, expectedCustBalance)
	fmt.Printf("System Bench Balance:   %d cents (Expected: %d)\n", sysAcc.Balance, expectedSysBalance)
	fmt.Printf("Ledger Balance Conservation: %d (Expected: 0)\n", custAcc.Balance+sysAcc.Balance)
	fmt.Println("==================================================")
}
