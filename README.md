# Tomato Live — Order Dispatch & Live Tracking Backend

FastAPI + async SQLAlchemy 2.0 (`asyncpg`) + PostgreSQL 16 + Redis 7 backend for idempotent order management, HMAC-signed payment webhooks, high-frequency rider GPS ingestion, queue-driven atomic dispatch with 30s offer expiry, and real-time Server-Sent Events (SSE) tracking with dynamic ETA.

## Architecture

- **`api`** (`uvicorn app.main:app --host 0.0.0.0 --port 8000`): REST & SSE API server with automatic table creation on startup and OpenAPI docs at `/docs`.
- **`worker`** (`python -m app.worker`): Standalone async dispatch worker running two loops:
  - `dispatch_loop`: `BRPOP dispatch:queue` → `GEOSEARCH riders:geo` (15 km ascending) → atomic Redis Lua offer creation (30s TTL).
  - `expiry_loop`: Polls `offers:expiring` every 0.5s, marks expired offers, and re-queues unassigned `READY` orders.
- **`postgres`** (`postgres:16-alpine`): Stores `actors`, `orders`, `order_events`, `idempotency_records`, and `webhook_events`.
- **`redis`** (`redis:7-alpine`): Stores `riders:geo`, `rider:online:{id}`, `rider:pos:{id}`, `rider:meta:{id}`, `offers:expiring`, `dispatch:queue`, atomic lock keys, and `track:order:{order_id}` Pub/Sub channels.

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql+asyncpg://tomato:tomato@postgres:5432/tomato` | Async PostgreSQL connection URI |
| `REDIS_URL` | `redis://redis:6379/0` | Redis connection URI |
| `JWT_SECRET` | `dev_secret_key_change_me` | HS256 signing key for actor JWTs |
| `ENABLE_EVAL_HOOK` | `true` | Enables `POST /api/eval/actors` |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 secret for `POST /api/payments/webhook` |
| `GEMINI_API_KEY` | `None` | Optional Gemini API key for tool-calling support responses |
| `GEMINI_MODEL` | `gemini-2.5-flash` | Gemini model name used by `POST /api/support/ask` |
| `RATE_LIMIT_PER_MIN` | `600` | Sliding-window request limit per actor/IP and route group |

## Quick Start

```bash
docker compose up -d --build
docker compose exec api pytest -v
```

### Run the 100-Rider / 240-Order Simulator

```bash
docker compose exec api python scripts/simulate.py
```

Supports CLI overrides such as `--riders`, `--orders`, `--capacity`, and `--ping-interval`.

OpenAPI interactive docs: `http://localhost:8000/docs`.

## Error Envelope

All errors return the unified JSON structure:

```json
{
  "error": {
    "code": "STRING_CODE",
    "message": "Human-readable description",
    "details": null
  }
}
```

## Key Endpoints

- `POST /api/eval/actors` — Seed riders, restaurants, and customers and mint JWTs (when `ENABLE_EVAL_HOOK=true`).
- `POST /api/orders` — Create an order (`customer`/`admin`, requires `Idempotency-Key` header).
- `GET /api/orders/{order_id}` — Fetch order state.
- `POST /api/orders/{order_id}/status` — Strictly enforced state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`, plus legal `CANCELLED` transitions). Requires `payment_status == "PAID"` before `PLACED -> ACCEPTED`.
- `POST /api/payments/webhook` — Raw-body HMAC-SHA256 signed webhook (`X-Signature: t=<unix>,v1=<hex>`), 5-minute replay window, idempotent via `webhook_events`.
- `POST /api/riders/{rider_id}/location` — High-frequency Redis-only GPS ping (`GEOADD`, 60s online TTL, HSET pos, live Pub/Sub fan-out).
- `GET /api/riders/{rider_id}/offers` — List active, non-expired dispatch offers for a rider.
- `POST /api/riders/{rider_id}/offers/{offer_id}/accept` — Atomic Lua accept locking order assignment and rider capacity.
- `GET /api/orders/{order_id}/track` — Live SSE order tracking stream.
- `POST /api/support/ask` — Grounded AI support endpoint with read-only DB/Redis tools and ops delay classification.

## Grounded AI Support (`POST /api/support/ask`)

Requires a valid JWT (`customer` must own the order; returns `403 FORBIDDEN` or `404 ORDER_NOT_FOUND` in the unified error envelope).

```json
{
  "order_id": "<ORDER_ID>",
  "question": "Why is my order late?"
}
```

Executes two read-only grounding tools against live PostgreSQL + Redis state:
1. `get_order_snapshot(order_id)` — Exact status, payment status, rider ID, live Redis coordinates, online state, and dynamic ETA.
2. `get_order_timeline_and_delay(order_id)` — `order_events` timestamps, per-stage elapsed durations, dispatch retry count, and delay classification:
   - `NO_DELAY`
   - `PAYMENT_PENDING`
   - `RESTAURANT_PREP_DELAY` (`ACCEPTED -> READY` > 15 min)
   - `NO_RIDER_AVAILABLE` (`READY` unassigned > 2 min or repeated dispatch retries)
   - `PICKUP_DELAY` (`READY` with rider assigned > 8 min)
   - `TRANSIT_DELAY` (`PICKED_UP` > 25 min)
   - `ORDER_CANCELLED`

When `GEMINI_API_KEY` is configured, answers are generated via the `google-genai` SDK with `temperature=0` and function declarations for both tools. When unset (offline/grading mode), a deterministic grounded synthesizer produces the response directly from those exact tool outputs.

## Bonus: Redis Sliding-Window Rate Limiting

`app/rate_limit.py` implements an atomic Lua sliding-window limiter using Redis sorted sets (`ZREMRANGEBYSCORE`, `ZCARD`, `ZADD`, `EXPIRE`) per `(actor_id or client_ip, route_group)` returning `X-RateLimit-Limit` / `X-RateLimit-Remaining` headers and `429 RATE_LIMIT_EXCEEDED` in the unified error envelope. It is automatically skipped when `ENABLE_EVAL_HOOK=true` and for `/api/eval/*`, `/api/riders/*/location`, `/health`, and OpenAPI doc paths.

## Live SSE Tracking (`GET /api/orders/{order_id}/track`)

### Authentication & Authorization

Requires `Authorization: Bearer <jwt>`.

- `admin`: Can track any order.
- `customer`: Must match `order.customer_id` (otherwise `403 FORBIDDEN`).
- `restaurant`: Must match `order.restaurant_id` (otherwise `403 FORBIDDEN`).
- `rider`: Must match `order.rider_id` (otherwise `403 FORBIDDEN`).
- Missing order returns `404 ORDER_NOT_FOUND`.

### Response Headers

```text
Content-Type: text/event-stream
Cache-Control: no-cache
Connection: keep-alive
X-Accel-Buffering: no
```

### Event Stream Format

Keepalive comments (`: keepalive\n\n`) are emitted every 15 seconds when idle. Streams close gracefully after emitting a terminal status update (`DELIVERED` or `CANCELLED`).

1. **`snapshot`** (emitted immediately upon connection):

```text
event: snapshot
data: {"type":"snapshot","order_id":"...","status":"PICKED_UP","rider_id":"...","rider_location":{"lat":12.97,"lng":77.59},"eta_seconds":245,"timestamp":1766428800}
```

2. **`location_update`** (emitted on rider GPS ping):

```text
event: location_update
data: {"type":"location_update","order_id":"...","rider_id":"...","lat":12.98,"lng":77.60,"eta_seconds":140,"timestamp":1766428805}
```

3. **`status_update`** (emitted on status transitions and `payment.succeeded`):

```text
event: status_update
data: {"type":"status_update","order_id":"...","status":"DELIVERED","rider_id":"...","eta_seconds":0,"timestamp":1766428920}
```

4. **`rider_assigned`** (emitted when a rider accepts a dispatch offer):

```text
event: rider_assigned
data: {"type":"rider_assigned","order_id":"...","rider_id":"..."}
```

### Dynamic ETA Formula (`app/eta.py`)

Uses Haversine distance with ~25 km/h (`6.94 m/s`) average city speed:

- `DELIVERED` / `CANCELLED`: `0`
- `PICKED_UP`: `max(30, int(rider_to_delivery_m / 6.94) + 30)`
- `READY` (rider assigned with location): `int((rider_to_rest_m + rest_to_delivery_m) / 6.94) + 120`
- `READY` (no rider assigned yet): `int(rest_to_delivery_m / 6.94) + 300`
- `PLACED` / `ACCEPTED`: `int(rest_to_delivery_m / 6.94) + 600`

### Example with `curl`

```bash
curl -N -H "Authorization: Bearer <TOKEN>" \
  http://localhost:8000/api/orders/<ORDER_ID>/track
```

## Architecture Walkthrough Q&A

1. **How is double-assignment prevented under concurrency?**
   Offer acceptance runs inside a single indivisible Redis Lua script (`ACCEPT_OFFER_LUA` in `app/dispatch_lua.py`) that verifies offer existence/ownership, expiry deadline, `order:assigned:{order_id}` absence, and `active_orders < capacity` before atomically mutating all lock and counter keys. PostgreSQL then performs a conditional `UPDATE orders SET rider_id = :rider_id WHERE id = :order_id AND rider_id IS NULL AND status = 'READY'`; if 0 rows match, Redis keys are rolled back atomically.

2. **What happens when a rider accepts an offer after the 30-second timeout?**
   `expiry_loop` in `app/worker.py` polls `offers:expiring` every 0.5s, removes the expired offer atomically via `EXPIRE_OFFER_LUA`, stores a 5-minute `offer:expired:{offer_id}` marker, and re-queues the still-unassigned `READY` order onto `dispatch:queue` for the next nearest rider. Any late accept by the timed-out rider hits either the timestamp check (`now > expires_at`) or the `offer:expired:{offer_id}` marker and returns `409 OFFER_EXPIRED`.

3. **How do 5-second rider GPS pings scale without overloading PostgreSQL?**
   `POST /api/riders/{rider_id}/location` performs zero PostgreSQL writes. Every ping pipelines three in-memory Redis operations (`GEOADD riders:geo <lng> <lat> <rider_id>`, `SET rider:online:<id> 1 EX 60`, and `HSET rider:pos:<id> ...`), computes dynamic ETA for active orders, and fans out `location_update` events over Redis Pub/Sub (`track:order:{order_id}`). Silent riders automatically drop out of dispatch eligibility when their 60-second TTL expires.
