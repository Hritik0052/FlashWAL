# FlashWAL

**Embedded, Crash-Safe Event Streaming & Micro-Batching Engine for Python, Accelerated by Rust**

> *"SQLite for message queues"* — a single `pip install` replaces Redis, RabbitMQ, or Kafka for single-node applications.

---

## Why FlashWAL?

Running a background task queue in Python today means deploying and paying for external infrastructure (Redis + Celery, RabbitMQ, Kafka). For single-node apps — an AI inference server, a FastAPI backend on a VPS, an IoT gateway — that's overkill.

FlashWAL runs **inside your Python process**. No separate servers. No network hops. No DevOps overhead.

| Problem | How FlashWAL Solves It |
|---|---|
| `asyncio.Queue` loses data on crash | Disk-backed Write-Ahead Log with CRC32 checksums survives `SIGKILL` and power loss |
| AI models are slow processing one request at a time | Hierarchical Timing Wheel batches requests within strict latency SLAs (e.g. 10ms) |
| Unbounded queues cause OOM kills under traffic spikes | Fixed-size Ring Buffer with explicit backpressure (`BufferFullError` / HTTP 429) |

## Quick Start

```bash
pip install flashwal
```

```python
from flashwal import StreamEngine, EngineConfig, BufferFullError

# Initialize — auto-detects hardware (1GB Free Tier vs 8GB+ VPS)
engine = StreamEngine(data_dir="./wal_data", config=EngineConfig.auto_detect())

# Producer: publish events with backpressure protection
def ingest_prompt(user_id: str, prompt: str):
    try:
        engine.publish(topic="llm_batch", key=user_id.encode(), payload=prompt.encode())
    except BufferFullError:
        return {"status": "overloaded", "retry_after_ms": 50}

# Consumer: fires when 32 items arrive OR 10ms elapses (whichever first)
@engine.batch_consumer(topic="llm_batch", max_batch_size=32, max_wait_ms=10)
def run_inference_batch(records):
    prompts = [rec.value.decode("utf-8") for rec in records]
    return model.generate_batch(prompts)
```

## Architecture

```
[ Incoming Traffic (FastAPI / Django / Sensor) ]
                        |
                        v  engine.publish(topic, key, payload)
+---------------------------------------------------------------+
|                      FLASHWAL ENGINE                          |
|                                                               |
|  [ Ring Buffer ]  -->  Capacity & Backpressure Check          |
|        |               (Rejects at >= 90% full)               |
|        v                                                      |
|  [ Write-Ahead Log ] -->  Sequential Disk Append + CRC32     |
|        |                  (Group Commit fsync every 5ms/500)  |
|        v                                                      |
|  [ Timing Wheel ]  -->  O(1) Deadline Timer                  |
|                         (Fires at batch_size OR SLA timeout)  |
+---------------------------------------------------------------+
                        |
                        v  Optimal Record Batch
            [ @engine.batch_consumer Worker ]
```

**Three core components, each solving a distinct problem:**

1. **Write-Ahead Log (WAL)** — Binary append-only log with 18-byte frame headers (`timestamp | CRC32 | key_len | value_len | payload`). Survives crashes via CRC32 validation and tail truncation on recovery.

2. **Ring Buffer** — Pre-allocated, power-of-2 circular buffer using bitwise index masking for O(1) enqueue/dequeue. Enforces a hard memory cap with backpressure at 90% utilization.

3. **Hierarchical Timing Wheel** — O(1) timer scheduling that fires batch delivery either when enough items accumulate or when the latency SLA deadline expires, whichever comes first.

## Performance Targets

| Metric | Pure Python | With Rust (PyO3) |
|---|---|---|
| Throughput | >= 50,000 events/sec | >= 250,000 events/sec |
| p99 batch jitter | within SLA | <= 1.5ms beyond `max_wait_ms` |
| Memory (1GB instance) | <= 256 MB | <= 256 MB |
| Crash durability | Zero data loss | Zero data loss |

## Project Structure

```
flashwal/
├── pyproject.toml              # Maturin build config (Python + Rust)
├── Cargo.toml                  # Rust crate config (PyO3, crc32fast)
├── src/                        # Rust core (Phase 3)
│   ├── lib.rs                  # PyO3 module exports
│   ├── ring_buffer.rs          # Lock-free ring buffer
│   └── codec.rs                # Binary frame encoder & CRC32
├── python/flashwal/            # Python API & control plane
│   ├── __init__.py             # Public exports (StreamEngine, EngineConfig)
│   ├── config.py               # Hardware auto-detection (/proc/meminfo)
│   ├── wal.py                  # Write-Ahead Log & crash recovery
│   ├── timing_wheel.py         # O(1) batch scheduler
│   ├── engine.py               # Core orchestrator & @batch_consumer
│   └── cli.py                  # Benchmark & recovery CLI
└── tests/
    ├── test_wal_recovery.py    # SIGKILL & corruption recovery tests
    ├── test_timing_wheel.py    # SLA latency & batch boundary tests
    └── bench_throughput.py     # Python vs Rust benchmark harness
```

## Development Phases

| Phase | Focus | Key Milestone |
|---|---|---|
| **1** | Crash-safe binary WAL (Pure Python) | Pass SIGKILL chaos test with 100% recovery |
| **2** | Ring Buffer + Timing Wheel (Pure Python) | Dynamic batching under simulated traffic bursts |
| **3** | Rust acceleration via PyO3 & Maturin | 5x-10x throughput improvement over Phase 2 |
| **4** | Multi-process IPC, telemetry, packaging | Publish v1.0 wheel; 4-worker FastAPI load test |

## Tech Stack

- **Python 3.10+** — Public API, orchestration, hardware detection
- **Rust** — Hot-path acceleration (binary framing, CRC32, ring buffer)
- **PyO3 + Maturin** — Zero-copy Rust-to-Python bindings and wheel packaging
- **Target OS** — Ubuntu Linux x86_64 (1GB Free Tier through 8GB+ VPS)

## License

MIT
