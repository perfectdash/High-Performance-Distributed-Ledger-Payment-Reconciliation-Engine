# High-Performance Double-Entry Distributed Ledger & Reconciliation Engine

[![Go Version](https://img.shields.io/badge/Go-1.26+-00ADD8.svg?style=flat&logo=go)](https://go.dev/)
[![Database](https://img.shields.io/badge/Database-SQLite_WAL-003B57.svg?style=flat&logo=sqlite)](https://sqlite.org/)
[![Resiliency](https://img.shields.io/badge/Resiliency-ACID_&_Idempotent-brightgreen.svg?style=flat)](#)
[![Performance](https://img.shields.io/badge/Throughput-1500+_RPS-blue.svg?style=flat)](#)

A production-grade, double-entry financial ledger and payment reconciliation engine designed for high-concurrency, low-latency transaction processing. Built in **Go**, the engine utilizes a pure-Go **SQLite** driver configured in **WAL (Write-Ahead Logging)** mode, coupled with an **in-memory lock sharding pool** and **Optimistic Concurrency Control (OCC)** to support safe, high-throughput transactions.

---

## 🏗️ System Architecture

The following diagram illustrates how payment requests flow through the API gateway, lock pool, ledger validation rules, OCC database storage, and the background audit reconciler:

```mermaid
graph TD
    Client[Client Request] -->|POST /transactions| Idem[Idempotency Middleware]
    Idem -->|Check Key| IdemDB{Key Exists?}
    
    IdemDB -->|Yes: Processing| Conflict[409 Conflict]
    IdemDB -->|Yes: Completed| Replay[Replay Cached HTTP Response]
    
    IdemDB -->|No: Claim Key| LockPool[In-Memory Lock Pool]
    
    LockPool -->|1. Hash Account IDs| Shards[Lock Shard Mutexes]
    LockPool -->|2. Sort Lexicographically| Shards
    LockPool -->|3. Acquire Locks| Service[Ledger Service]
    
    Service -->|4. Execute SQL Tx| DBTx[ACID Database Transaction]
    DBTx -->|Verify Conservation| LedgerRules[Double-Entry Check]
    DBTx -->|Verify Balance| OverdraftRules[Overdraft Protection]
    DBTx -->|Compare Version| OCC[Optimistic Concurrency Control]
    
    OCC -->|OCC Lock Fail| Retry[Backoff + Jitter Retry]
    Retry --> DBTx
    OCC -->|Commit| DB[(SQLite WAL DB)]
    
    DB -->|Periodic Pull| Auditor[Background Auditor]
    Auditor -->|Compare Accounts vs Entries| IntAudit[Internal Audit]
    Auditor -->|Compare local vs Bank Logs| ExtAudit[External Gateway Reconciliation]
    ExtAudit -->|Log Mismatch| Anomalies[Reconciliation Anomalies Log]
```

---

## ⚡ Core Technical Features & Design Choices

### 1. In-Memory Lock Sharding & Deadlock Prevention
To maximize concurrent throughput in SQLite and prevent heavy database-level locking, we implement an **in-memory sharded lock pool** (`internal/ledger/lock.go`):
- **Lock Hashing**: Account IDs are hashed (FNV-1a) into a pool of 1,024 pre-allocated Mutex shards to distribute lock contention.
- **Deadlock Prevention**: When a transaction affects multiple accounts, their shard indices are **deduplicated and sorted lexicographically** before acquiring locks. This prevents circular lock dependencies (deadlocks).
- **Concurrency**: Parallel transactions touching different accounts run completely in parallel, while conflicting transactions queue in memory before hitting the database.

### 2. Double-Entry Integrity & Conservation of Value
- **Strict Ledger Rules**: Every transaction must have at least two entries (e.g., a debit from a source and a credit to a destination). The algebraic sum of all entry amounts in a transaction must equal exactly `0` (Conservation of Value).
- **Overdraft Protection**: Standard accounts are blocked from overdrafts (balance cannot go negative). System/liquidity accounts (e.g., prefix `system:` or `sys_`) are exempted, allowing them to carry negative balances representing reserve allocations.

### 3. Optimistic Concurrency Control (OCC) with Exponential Backoff
As a secondary layer of safety, the database schema implements version numbers on accounts.
- **OCC Check**: Updates evaluate row versions:
  ```sql
  UPDATE accounts 
  SET balance = ?, version = version + 1, updated_at = CURRENT_TIMESTAMP
  WHERE id = ? AND version = ?
  ```
- **Retries with Jitter**: If `RowsAffected == 0` (indicating a race condition), the `LedgerService` catches the conflict and retries the transaction. It uses **exponential backoff with random jitter** to disperse write collisions under high load.

### 4. Zero-Leak Idempotency Middleware
To prevent double-charging or duplicate transfers during network retries, an HTTP middleware intercepts `/transactions` requests:
- **State Machine**: Idempotency keys are saved to SQLite with a status of `processing` or `completed`.
- **Concurrent Guard**: A secondary request with a `processing` key immediately receives `409 Conflict`.
- **Response Replay**: Once completed, subsequent requests with the same key bypass the ledger entirely, returning the cached HTTP status code and response body.

### 5. Automated Reconciliation Auditor
Reconciliation detects data drift or ledger tampering. The `Auditor` runs periodically:
- **Internal Audit**: Compares `accounts.balance` directly against the mathematical sum of all ledger entries for each account.
- **External Audit**: Connects to the `Mock Gateway` API, pulling external transaction lists and reconciling matching transaction IDs and amounts. Any discrepancies (under-settlements, amount mismatches, missing records) are logged to the `reconciliation_logs` table.

---

## 📈 Performance Benchmarks

Stress tests were conducted simulating **20 concurrent goroutines** submitting **1,000 parallel transactions** to the HTTP API.

```text
================ Benchmark Results ================
Duration:         638.1633ms
Total Requests:   1000
Successes:        1000
Failures:         0
Throughput (RPS): 1567.00 reqs/sec
===================================================

============ Financial Reconciliation ============
Customer Bench Balance: 10000 cents (Expected: 10000)
System Bench Balance:   -10000 cents (Expected: -10000)
Ledger Balance Conservation: 0 (Expected: 0)
==================================================
```

- **Throughput**: Sustains **1,500+ requests per second** on local SQLite.
- **Data Correctness**: Zero transaction failures, zero ledger discrepancies, and perfect balance conservation.

---

## 🛠️ Setup & Execution

### Prerequisites
- **Go v1.24+** (Uses pure-Go SQLite `modernc.org/sqlite` — **No CGO/GCC compiler required**)

### 1. Download Dependencies & Vendor
```bash
go mod vendor
```

### 2. Run Integration Tests
```bash
go test -mod=vendor -v ./tests/...
```

### 3. Start the Server
Runs the Ledger API on port `8080`, the Mock Payment Gateway on port `8081`, and activates the background reconciler:
```bash
go run -mod=vendor cmd/api/main.go
```

### 4. Run the Performance Stress Test
While the server is running, execute the benchmark:
```bash
go run -mod=vendor cmd/benchmark/main.go
```
