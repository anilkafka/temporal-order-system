# Order Processing Workflow — Temporal SDK (Python)

## Background

At Confluent, I worked with several enterprise customers building event-driven applications on Kafka. One recent POC involved an order processing system, and it exposed a familiar problem: Kafka moves data reliably but gives you no visibility into where a specific order is in its lifecycle. I built this same workflow in Temporal to show exactly what changes with durable execution. 

---

## Architecture

```
order placed
      │
      ▼
check_inventory ──── fail ──► ValueError → cancelled (out of stock)
      │
      ▼
generate_invoice
      │
      ▼
process_payment ──── fail ──► compensation: restock_inventory (saga)
      │
      ▼
notify_warehouse
      │
      ▼
┌─────┴──────────────────────┐
│  asyncio.gather — parallel │
│  email + sms + finance     │
└────────────────────────────┘
      │
      ▼
completed
```

---

## Project Structure

```
├── activities.py      ← @activity.defn functions + OrderInput dataclass
├── workflows.py       ← OrderWorkflow with @workflow.init, signals, queries
├── worker.py          ← Worker setup and startup
├── starter.py         ← Submits orders, queries status, cancels workflows
├── api.py             ← FastAPI bridge (HTTP → Temporal)
├── index.html         ← Frontend demo
├── test_workflow.py   ← Official Temporal testing framework
├── pytest.ini         ← asyncio_mode = auto
└── README.md
```

---

## SDK Features Used

| Feature | Where | Why |
|---|---|---|
| `@workflow.defn` | workflows.py | Marks class as workflow |
| `@workflow.init` | workflows.py | Constructor receives workflow input |
| `@workflow.run` | workflows.py | Entry point |
| `@workflow.query` | workflows.py | Read status without affecting execution |
| `@workflow.signal` | workflows.py | Cancel order mid-flight |
| `workflow.logger` | workflows.py | Suppressed during replay |
| `@activity.defn` | activities.py | Marks function as activity |
| `activity.logger` | activities.py | Activity-aware logging |
| `@dataclass` input | activities.py | Strongly typed vs loose dict |
| `RetryPolicy` | workflows.py | 3 attempts, ValueError non-retryable |
| `asyncio.gather` | workflows.py | Parallel notifications |
| `ActivityError` | workflows.py | Catches payment failure |
| `asyncio.CancelledError` | workflows.py | External cancellation cleanup |
| `WorkflowEnvironment` | test_workflow.py | Time-skipping test server |
| `ActivityEnvironment` | test_workflow.py | Unit test activities |

---

## Kafka vs Temporal — The Gap

| Concern | Kafka microservices | Temporal |
|---|---|---|
| Retry logic | Hand-rolled per service | RetryPolicy built in |
| Dead letter queue | Manual topic + producer | Automatic |
| Idempotency | Custom dedup table | Workflow ID |
| Saga compensation | Produce event, hope consumed | Native except block |
| Workflow state | Piece together logs | Web UI + queries |
| Cancellation | Custom signal topic | Built-in cancel() |
| Visibility | Check each topic separately | Single execution history |

---

## Setup

```bash
pip3 install temporalio fastapi uvicorn pytest pytest-asyncio
```

---

## How to Run

**Terminal 1 — Temporal server:**
```bash
temporal server start-dev
```

**Terminal 2 — Worker:**
```bash
python3 worker.py
```

**Terminal 3 — Submit orders:**
```bash
python3 starter.py success
python3 starter.py payment_fail
python3 starter.py out_of_stock
```

**Query a running workflow:**
```bash
python3 starter.py query 8821
```

**Cancel a running workflow:**
```bash
python3 starter.py cancel 8821
```

**Terminal 4 — API (optional, for frontend):**
```bash
python3 api.py
```

**Frontend:**
```bash
open index.html
```

**Web UI:**
```
http://localhost:8233
```

**Tests:**
```bash
pytest test_workflow.py -v
```

---

## Scenarios

| Command | What happens |
|---|---|
| `starter.py success` | All 5 steps complete — payment approved, shipped |
| `starter.py payment_fail` | Payment declined → compensation restocks inventory |
| `starter.py out_of_stock` | Inventory check fails → order cancelled at Step 1 |
