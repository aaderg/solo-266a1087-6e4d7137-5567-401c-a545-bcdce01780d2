# Wind-farm edge gateway + offline center simulator

An edge gateway that buffers turbine reading batches on a small local disk
while the uplink to the central collector is down, and forwards them, in
order, once it is back.

## Guarantees

| Requirement | How it is met |
|---|---|
| Ack only after the batch is on disk | Payload file is written and `fsync`ed, then the ledger row is committed (`synchronous=FULL`), and only then the gateway answers `202`. |
| Timeout + resend of the same batch is idempotent | `UNIQUE(machine_id, seq)` in SQLite plus a per-machine contiguous-ack high-water mark. Even a batch whose ledger row has already been reclaimed answers `200 duplicate`; it is never stored or forwarded a second time. |
| Survive `kill -9` / restart without double entry | Every state transition is a SQLite transaction. Batches that were in flight are re-sent after restart; the center dedups by `(machine_id, seq)` and returns the expected seq. |
| Strict order per machine | At most one in-flight batch per machine; the next batch is sent only after the previous is acknowledged. |
| Confirmed batches never occupy cache space | On confirmation the row is deleted and the payload unlinked in one transaction; a background janitor truncates the WAL and `VACUUM`s free pages, so the SQLite footprint — and the available capacity — stays bounded independently of the cumulative number of uploads. |
| Cache never exceeds `CACHE_LIMIT_BYTES` | Admission checks `unacked_bytes + size <= capacity`, where `capacity` is the limit minus the measured SQLite/WAL footprint and a reserve; otherwise `507`. The janitor sizes every purge and VACUUM to the measured headroom, so even mid-maintenance the whole directory stays under the limit. `cached_dir_bytes` in `/stats` is the measured directory usage. |
| Cache full ⇒ `507` with cause | `507` body carries `reason` (`cache_full` or `machine_quota_exceeded`), `used_bytes`, `capacity_bytes`, `limit_bytes`, `machine_used_bytes`, `machine_quota_bytes`, a human `error` and a `hint`. |
| One machine can't crowd out the rest | Each machine's unconfirmed backlog is capped at `CACHE_MACHINE_SHARE` of the capacity (default 0.5), so a machine that can never drain cannot starve the others. |
| Center recovers without a gateway restart | Forwarder retries failed batches with exponential backoff; a paused or restarted center is picked up automatically. |
| One rejected machine doesn't stall the rest | The forwarder works per machine with independent backoff; failures are isolated. |
| A machine is not refused because *other* machines' confirmed data sits around | Confirmed data is deleted immediately, and capacity is shared — confirmed data consumes nothing. |
| Upgrading an affected gateway in place | A data directory from the build that retained acknowledged rows is migrated automatically on startup: its `acked` rows are purged in headroom-sized chunks and the database compacted, while unacknowledged batches are forwarded in order without loss. Uploads continue throughout, and the usable capacity recovers. |
| Any kill/restart: acked batches arrive in order, no gaps, no duplicates | Acked-before-kill batches are already committed; in-flight/rejected batches are retried; the center's order + dedup filters make the final ledger a contiguous, duplicate-free sequence. The janitor's work is idempotent, so a kill during cleanup leaves the same guarantees. |

## Running

### Docker Compose (recommended)

```sh
docker compose up --build
```

* Gateway: <http://localhost:8080>
* Center simulator: <http://localhost:8090>

Configuration is via environment variables in `docker-compose.yml`:

| Variable | Default | Meaning |
|---|---|---|
| `CACHE_LIMIT_BYTES` | `52428800` (50 MiB) | Hard cap for the gateway's cache directory; minimum 1 MiB. |
| `CACHE_MACHINE_SHARE` | `0.5` | Fair share of the capacity one machine may occupy with unconfirmed batches. |
| `CENTER_URL` | `http://center:8090` | Where batches are forwarded. |
| `GATEWAY_DATA_DIR` | `/data` | Durable state directory (a Docker volume). |
| `CENTER_DATA_DIR` | `/data` | Center simulator state. |
| `JANITOR_INTERVAL_SECONDS` | `1.0` | Idle cadence of the background reclamation thread (it runs faster while actively draining a legacy ledger). |

### Without Docker

```sh
# terminal 1
CENTER_DATA_DIR=/tmp/center python3 -m center.app
# terminal 2
GATEWAY_DATA_DIR=/tmp/gw CACHE_LIMIT_BYTES=1048576 python3 -m gateway.main
```

Only the Python 3.11 standard library is used, so no install step is needed.

## Gateway API

### `POST /ingest` — upload a batch

```sh
curl -s -X POST localhost:8080/ingest \
  -H 'Content-Type: application/json' \
  -d '{"machine_id":"WT01","seq":1,"samples":[{"t":1730000000,"power_kw":1800}]}'
```

| Status | Meaning |
|---|---|
| `202` | Newly stored on disk; safe to forget. |
| `200` | Already stored (retransmission); `duplicate: true`. |
| `400` | Malformed request; nothing stored. |
| `507` | Cache full; nothing stored. Body explains why (`reason: cache_full` or `machine_quota_exceeded`). Retry later; the gateway drains on its own. |

`seq` is per machine, starts at 1 and increases by one per batch.

### `GET /stats`

```json
{
  "unacked_batches": 3,
  "unacked_bytes": 1024,
  "limit_bytes": 1048576,
  "capacity_bytes": 637312,
  "machine_quota_bytes": 318656,
  "cached_dir_bytes": 345728,
  "per_machine": {"WT01": {"batches": 3, "bytes": 1024}}
}
```

`capacity_bytes` is `limit_bytes` minus the measured SQLite/WAL footprint and
a small reserve, so the *whole* cache directory stays under the limit;
`cached_dir_bytes` reports that directory's measured usage.

### `GET /machines`

Per-machine forwarding state: `pending_batches`, `contiguous_acked`,
`next_expected_msg`, `forward_disabled`, `last_error`.

### `POST /machines/resume`

`{"machine_id": "WT01"}` — clear the "persistently rejected" flag so the
forwarder retries immediately (instead of at its long backoff).

## Center simulator API

### `POST /ingest` — used by the gateway, also callable directly

Replies `200` with `{status: "accepted"|"duplicate", expected_seq}`; `409` for
out-of-order, `503` while paused, `422` for a rejected machine, `507` when
its own capacity is exhausted. Every reply carries `expected_seq`.

### Admin controls

```sh
# pause / resume all ingestion
curl -s -X POST localhost:8090/admin/pause  -d '{"paused": true}'
curl -s -X POST localhost:8090/admin/pause  -d '{"paused": false}'

# persistently reject / accept a machine
curl -s -X POST localhost:8090/admin/reject -d '{"machine_id":"WT02","reject":true}'
curl -s -X POST localhost:8090/admin/reject -d '{"machine_id":"WT02","reject":false}'

# inspect
curl -s localhost:8090/admin/state
curl -s localhost:8090/ledger/WT01
```

## Tests

```sh
python3 -m unittest discover -s tests -v
```

The suite starts real gateway and center processes on ephemeral ports and
exercises: durable ack, duplicate uploads (including batches whose ledger row
was already reclaimed), ordered forwarding, `507` when full, pause/resume
without restart, one rejected machine not blocking others, `kill -9` of the
gateway mid-stream followed by a restart with a contiguous, duplicate-free
center ledger, and an in-place upgrade of a data directory bloated by the
build that retained every acknowledged batch — with the cache cap measured
throughout and the usable capacity fully recovered.
