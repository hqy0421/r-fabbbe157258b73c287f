# Bulkhead

The bulkhead pattern limits the number of concurrent executions to prevent resource exhaustion. Named after the compartments in a ship's hull that prevent a single breach from sinking the entire vessel.

## Concepts

A bulkhead acts as a semaphore that limits how many calls can execute simultaneously:

```
                    Bulkhead (max_concurrent=3)
                    ┌──────────────────────────┐
Request 1 ────────> │  Slot 1: [executing]     │
Request 2 ────────> │  Slot 2: [executing]     │
Request 3 ────────> │  Slot 3: [executing]     │
                    └──────────────────────────┘
Request 4 ────────> REJECTED (BulkheadFullError)
```

This prevents a single slow dependency from consuming all available threads/connections in your application.

## Configuration

```python
from pyresilience import BulkheadConfig

config = BulkheadConfig(
    max_concurrent=10,  # Allow up to 10 concurrent executions
    max_wait=0.0,       # Fail immediately if no slot available (0 = no waiting)
    fair=False,         # Historical first-come, first-served behaviour
)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `max_concurrent` | `int` | `10` | Maximum number of concurrent executions |
| `max_wait` | `float` | `0.0` | Maximum seconds to wait for a slot. `0` means fail immediately. |
| `fair` | `bool` | `False` | Queue waiters in two groups (new calls, retries) and grant slots in strict 1:1 alternation. Requires `max_wait > 0`. |

## Usage

### Basic Bulkhead

```python
from pyresilience import resilient, BulkheadConfig

@resilient(bulkhead=BulkheadConfig(max_concurrent=5))
def query_database(sql: str) -> list:
    return cursor.execute(sql).fetchall()
```

If more than 5 calls are in progress, new calls raise `BulkheadFullError`.

### With Waiting

Allow callers to wait briefly for a slot:

```python
@resilient(bulkhead=BulkheadConfig(max_concurrent=10, max_wait=5.0))
def call_api() -> dict:
    return requests.get("https://api.example.com").json()
```

Callers wait up to 5 seconds for a slot. If no slot opens, `BulkheadFullError` is raised.

### Fair Queueing Between New Calls and Retries

A retrying call gives its slot back while it waits between attempts, then asks for a
slot again. When many retries wake up at once they compete with the calls that have
not run yet, and with plain first-come, first-served waiting a run of old retries can
make a new call sit in the queue until `max_wait` expires.

Set `fair=True` to queue waiters in two groups — new calls and retries — and grant a
free slot in strict 1:1 alternation between them. Within each group the order is
arrival order (FIFO). The first tie goes to a new call.

```python
@resilient(
    retry=RetryConfig(max_attempts=3, delay=1.0),
    bulkhead=BulkheadConfig(max_concurrent=5, max_wait=10.0, fair=True),
)
def call_api() -> dict:
    return requests.get("https://api.example.com").json()
```

With this configuration a new call waits at most one grant to the other group,
however many retries are queued behind it. Guarantees:

- A retry waiting between attempts holds no slot. Its slot is released before it
  sleeps and re-queued when it wakes up.
- In fair mode the retry budget is spent only after the retry has re-acquired a slot,
  so a retry that never gets a slot ("`BulkheadFullError`") costs no budget token.
- If an overall deadline (`TimeoutConfig.total_seconds`) is configured, the wait for a
  retry slot is capped by the time left: `min(max_wait, remaining)`.
- A call that times out or is cancelled leaves its queue; it is never granted a slot
  afterwards.
- New calls arriving while either queue is non-empty join the queue instead of taking
  a slot directly.

`fair=True` requires `max_wait > 0` and raises `ValueError` otherwise. The default
`fair=False` keeps the historical behaviour: waiters compete for the semaphore in no
particular order and `kind` is ignored.

### With Fallback

Return a degraded response instead of raising:

```python
from pyresilience import resilient, BulkheadConfig, FallbackConfig, BulkheadFullError

@resilient(
    bulkhead=BulkheadConfig(max_concurrent=10),
    fallback=FallbackConfig(
        handler=lambda e: {"status": "busy", "retry_after": 5},
        fallback_on=(BulkheadFullError,),
    ),
)
def get_data() -> dict:
    return requests.get("https://api.example.com/data").json()
```

### Protecting Database Connection Pools

```python
@resilient(bulkhead=BulkheadConfig(max_concurrent=20, max_wait=3.0))
def db_query(sql: str) -> list:
    with connection_pool.get_connection() as conn:
        return conn.execute(sql).fetchall()
```

## Async Loop Safety

`AsyncBulkhead` automatically detects event loop changes and recreates its internal semaphore. This makes it safe to use across multiple `asyncio.run()` calls without manual cleanup:

```python
@resilient(bulkhead=BulkheadConfig(max_concurrent=5))
async def my_func():
    return await some_async_call()

asyncio.run(my_func())  # First loop — semaphore created
asyncio.run(my_func())  # New loop detected — semaphore recreated automatically
```

## Events

| Event | When |
|-------|------|
| `EventType.BULKHEAD_REJECTED` | A call was rejected because the bulkhead is full |

## Exception

```python
from pyresilience import BulkheadFullError

try:
    result = my_function()
except BulkheadFullError:
    # No concurrent slots available
    return fallback_response()
```
