# Concurrent In-Memory Message Broker with Retry & DLQ

A thread-safe, high-performance in-memory message broker with wild-card topic subscription (`fnmatch`), asynchronous delivery via a thread-pool executor, automatic exponential backoff retry mechanisms, and Dead Letter Queue (DLQ) routing.

## Features
- **Pattern-Matching Topics**: Subscribe using patterns like `orders.*` or `*.processed`.
- **Asynchronous Execution**: Leverages Python's thread pool executors for non-blocking message dispatching.
- **Robust Error Handling**: Dynamic retry policies per subscriber with customizable exponential backoff.
- **Dead Letter Queue (DLQ)**: Failed message tracking with metadata and error logs after exhaustion of retry quotas.
- **Thread-Safe**: RLock synchronization guarding the inner subscribers registry and DLQ state.

## Structure
- `main.py`: The broker architecture, subscriber schema, and an interactive simulation script.
- `tests/test_main.py`: Comprehensive test coverage checking wildcards, threading, and DLQ triggers.
- `requirements.txt`: Project dependencies (primarily `pytest` for testing).

## How to Run
### Run the simulation
```bash
python main.py
```

### Run the tests
```bash
pip install -r requirements.txt
pytest
```
