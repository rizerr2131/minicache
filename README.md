# MiniCache

MiniCache is a tiny FastAPI service that exposes an in-memory LRU cache with optional TTL support. The goal is to demonstrate a concise cache implementation, not to replace production-grade systems.

## Features
- LRU eviction when the cache grows beyond its capacity
- TTL support to automatically expire keys
- Hit/miss counters for basic observability
- REST API to GET/SET values
- Background cleaner task that trims expired entries

## Running the API
1. Install dependencies:
   ```bash
   pip install fastapi uvicorn
   ```
2. Start the service:
   ```bash
   uvicorn src.api:app --reload
   ```
3. Interact with the endpoints:
   ```bash
   # store value with 10 second TTL
   curl -X POST http://localhost:8000/cache -H 'Content-Type: application/json' \
        -d '{"key": "foo", "value": "bar", "ttl": 10}'

   # retrieve value
   curl http://localhost:8000/cache/foo

   # inspect hit/miss counts
   curl http://localhost:8000/stats
   ```

## Design tradeoffs
- **In-memory only**: the cache stores data in-process using `OrderedDict`. This keeps the code compact but means data vanishes when the process stops and the cache cannot be shared across workers.
- **Single event loop cleaner**: an asyncio background task calls `MiniCache.cleanup()` on an interval. That keeps TTL pruning logic simple, but long intervals may retain expired keys slightly longer and short intervals can introduce overhead.
- **Basic serialization**: the API stores any JSON-compatible value, without schema validation or type safety. That keeps the API flexible but pushes responsibility to clients to keep payloads consistent.
- **Minimal locking**: no locks are used because the cache is intended for single-process FastAPI usage. Running under heavy multithreaded workloads would require additional synchronization.
