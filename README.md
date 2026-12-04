# MS3 — PDF CRUD, durable receipt and processing

MS3 is the system of record for PDF metadata, checksums, states and GridFS files. It receives requests from MS1, persists original bytes and a durable processing job, and returns before extraction finishes. A separate worker process uses the same service image and MongoDB namespace to claim/process jobs.

## HTTP contract

| Method | Path | Behavior |
|---|---|---|
| GET | `/ready` | Readiness including MongoDB/index availability |
| POST | `/documents/` | Validate, deduplicate and durably accept PDF |
| GET | `/documents` | List public document metadata |
| GET | `/documents/{document_id}` | Read state/result |

New receipt returns `202` only after durable acceptance, with a status URL. Duplicate checksum returns `200` with existing identity. States are `uploading`, `pending`, `processing`, `completed`, `failed`. General PATCH/DELETE mutation is not part of the public contract.

## Asynchronous processing model

MS3 stores file bytes in GridFS and metadata/job state in MongoDB. Since GridFS chunks and metadata are not a multi-document transaction, an upload reservation, lease and reconciler recover interrupted writes. Workers claim pending/expired processing jobs atomically; lease heartbeat records ownership and a fencing token rejects writes by stale workers. Results and retries are durable. Automatic retries are bounded (five actual extraction attempts and a ten-minute cycle window); permanent errors do not retry. Circuit breaker state is local to each worker, not globally coordinated.

The original is cleaned up according to the lifecycle/cleanup contract. Do not manually edit job states or remove GridFS files. Backup/restore and offline maintenance are administrative operations, disabled by default and require isolated targets and the documented approval/identity checks.

## Local development and tests

Python 3.12+ and `uv` are required. Clone this repository beside `pdfinfraestructure`; prepare the central `.env` locally from `.env.example`. Runtime and test Mongo identities/databases are separate; tests must use `MONGO_TEST_URL`, never app/root credentials.

```sh
uv sync --locked
uv run --env-file ../pdfinfraestructure/.env uvicorn src.main:app --host 0.0.0.0 --port 8000
uv run --locked pytest -q
```

Use `pdfinfraestructure/docker-compose.integration.yml` for the integrated system; do not combine the standalone Compose with it. Lease upload defaults are `UPLOAD_LEASE_SECONDS=120` and `UPLOAD_LEASE_RENEW_INTERVAL_SECONDS=30`; renewal interval must be shorter than lease duration.

See the [Infrastructure README](https://github.com/MauriValdes/pdfinfraestructure/blob/integration/stage6-final/README.md) for deployment, HTTP examples, Mongo identities, scaling, and evidence. Never commit `.env`, credentials or private data.

## Limits

MongoDB is single-node in the academic Compose topology. Upload state and GridFS require reconciliation because MongoDB standalone does not provide a transaction spanning all operations. Worker and MS2 scaling are manual; capacity/SLO are not certified.
