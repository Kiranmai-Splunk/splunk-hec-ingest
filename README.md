# splunk-hec-ingest

[![CI](https://github.com/Kiranmai-Splunk/splunk-hec-ingest/actions/workflows/ci.yml/badge.svg)](https://github.com/Kiranmai-Splunk/splunk-hec-ingest/actions/workflows/ci.yml)

A small, dependency-free Python service that polls a JSON REST API (for example a service-health or status endpoint) and forwards new records to **Splunk HTTP Event Collector (HEC)** — with batching, retry with exponential back-off, checkpointing so restarts never resend data, and secrets kept out of code and logs.

> Representative portfolio project using a synthetic API response. It is an independent implementation, not code from any employer or client.

## Business problem

Many teams need data from systems that cannot run a Universal Forwarder: SaaS APIs, vendor status pages, internal health endpoints. Ad-hoc scripted inputs tend to fail silently, resend duplicates after a restart, or leak tokens into logs. This service shows a production-style pattern for getting that data into Splunk reliably, for ITSI KPIs, dashboards or alerts.

## How it works

```
 REST API ──GET──► extract records ──► HEC event envelope ──► batch ──POST──► Splunk HEC
                         ▲                (index, sourcetype,          │
                         │                 time from record)           ▼
                    checkpoint ◄──── newest event time saved only after HEC acknowledges
```

| Concern | Approach |
|---|---|
| Duplicates after restart | Checkpoint file stores the newest event time; written atomically and only after HEC returns success |
| Transient failures | Retries 429/5xx and network errors with exponential back-off + jitter (max 5 attempts) |
| Permanent failures | 400/401/403 fail immediately with a clear error (retrying a bad token does not help) |
| Event time | Taken from a field in the record (`SOURCE_TIME_FIELD`) so `_time` reflects when the check ran, not when it was ingested |
| Secrets | Token read from the environment only; `Config.__repr__` never prints it; `.env` is git-ignored |
| Shutdown | Handles SIGTERM/SIGINT and stops after the current cycle |

## Quick start

```bash
git clone https://github.com/Kiranmai-Splunk/splunk-hec-ingest.git
cd splunk-hec-ingest
cp .env.example .env        # fill in HEC_URL, HEC_TOKEN, SOURCE_URL
pip install -e ".[dev]"
pytest -q
set -a; source .env; set +a
hec-ingest --once           # single cycle; omit --once to poll continuously
```

### Docker

```bash
docker build -t splunk-hec-ingest .
docker run --rm --env-file .env -v hec-data:/data splunk-hec-ingest
```

The image runs as a non-root user and stores its checkpoint on the `/data` volume.

## Configuration

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `HEC_URL` | yes | | e.g. `https://splunk:8088/services/collector/event` |
| `HEC_TOKEN` | yes | | HEC token (store in a secrets manager in production) |
| `SOURCE_URL` | yes | | JSON endpoint to poll |
| `HEC_INDEX` | | `main` | Target index (the token must be allowed to write to it) |
| `HEC_SOURCETYPE` | | `_json` | Sourcetype |
| `SOURCE_RECORDS_KEY` | | | Key holding the list of records, e.g. `services` |
| `SOURCE_TIME_FIELD` | | | Field to use as event time; enables checkpointing |
| `POLL_SECONDS` | | `60` | Poll interval |
| `BATCH_SIZE` | | `100` | Events per HEC request |
| `HEC_VERIFY_TLS` | | `true` | Set `false` only in a lab |

## Example search once data arrives

```spl
index=api_health sourcetype="svc:health:json"
| timechart span=5m avg(latency_ms) by service
```

```spl
index=api_health sourcetype="svc:health:json" status!="UP"
| stats latest(status) as status latest(error_rate) as error_rate by service region
```

## Testing

`pytest` starts a local fake HEC server and verifies: retry after a 503, no retry after a 403, giving up after the retry limit, correct `Authorization: Splunk <token>` header, batching, checkpoint de-duplication across restarts, and recovery from a corrupt checkpoint file.

## Security considerations

- No credentials in the repository; `.env.example` uses placeholder values only.
- Use HTTPS for HEC; the service warns if `HEC_URL` is plain HTTP.
- Scope the HEC token to the specific index it needs.
- Sample data is synthetic.

## Limitations

- Checkpointing relies on a monotonically increasing time field; sources without one are forwarded every cycle.
- Uses the HEC `/event` endpoint without indexer acknowledgement (`useACK`); add channel-based ACK for guaranteed delivery.
- Single source per process; run one container per source.

## Roadmap

- Optional HEC indexer acknowledgement
- Pagination and OAuth2 client-credentials for the source API
- Prometheus metrics for events sent and failures

## License

MIT — see [LICENSE](LICENSE).
