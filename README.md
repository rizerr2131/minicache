# MiniCache

MiniCache is a small in-memory cache service built with FastAPI-style routing.
It is still single-node and simple enough to read in one sitting, but the core is shaped around the kinds of problems that show up in real infra work: contention, tiering, TTL cleanup, memory pressure, and batched access.

## What It Does
- Shards keys across independent lock domains
- Uses a two-tier cache inside each shard: `hot` and `warm`
- Promotes warm entries on reads and demotes hot entries under pressure
- Tracks TTLs with a min-heap instead of full scans
- Supports batched `SET` and `MGET` paths grouped by shard
- Exposes service stats for hits, misses, promotions, demotions, evictions, expirations, and memory use

## Why This Version Is Better
- The cache no longer behaves like one global LRU list with a thin API on top.
- Hot and warm tiers make memory pressure visible and give the project a more realistic storage hierarchy.
- Multi-key operations now use shard-aware batching, which is closer to how high-throughput serving paths are usually built.
- Stats are detailed enough to reason about workload shape instead of just checking whether a key exists.

## Design
- Sharding: keys are hashed onto fixed shards to reduce lock contention.
- Tiering: each shard keeps a small hot segment and a larger warm segment using segmented LRU behavior.
- Expiration: TTL metadata is stored in a heap, and stale heap entries are ignored with per-entry versions.
- Cleanup: a background task drains expired keys in bounded batches.
- Memory control: writes are rejected if a single item exceeds the shard budget, and warm entries are evicted first when the shard is full.

## Run
```bash
pip install fastapi uvicorn
uvicorn src.api:app --reload
```

## Main Endpoints
```bash
curl -X POST http://localhost:8000/cache \
  -H 'Content-Type: application/json' \
  -d '{"key":"user:1","value":{"name":"Ada"},"ttl":60}'

curl http://localhost:8000/cache/user:1
curl http://localhost:8000/cache/user:1/ttl
curl http://localhost:8000/cache/user:1/exists

curl -X POST http://localhost:8000/cache/bulk \
  -H 'Content-Type: application/json' \
  -d '{"items":[{"key":"a","value":1},{"key":"b","value":2}]}'

curl -X POST http://localhost:8000/cache/mget \
  -H 'Content-Type: application/json' \
  -d '{"keys":["a","b","missing"]}'

curl -X POST http://localhost:8000/cache/user:1/expire \
  -H 'Content-Type: application/json' \
  -d '{"ttl":30}'

curl -X DELETE http://localhost:8000/cache/a
curl http://localhost:8000/stats
curl http://localhost:8000/info
curl http://localhost:8000/health
```

## Default Config
- Capacity: `50_000`
- Default TTL: `300s`
- Shards: `16`
- Max memory: `64 MiB`
- Hot tier ratio: `25%`
- Cleanup interval: `1s`

## Scope
This is not Redis, and it does not pretend to be.

Missing on purpose:
- Persistence
- Replication or clustering
- RESP compatibility
- Transactions, pub/sub, or scripting

The point of the project is a tight systems-focused cache core, not feature parity.
