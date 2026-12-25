# Monitor and drain a broker

Spooltail 1.5.0 serves probes and Prometheus metrics on the HTTP listener. Use a private network and [broker access](recovery.md#isolate-a-tenant). The two probe routes are public even on a protected broker. They return an empty body and carry no tenant, version or storage details.

| Request | Success | What to do on failure |
| --- | --- | --- |
| `GET /livez` | HTTP 200 when the HTTP server responds. Independent of storage. | Check process health and connectivity. |
| `GET /readyz` | HTTP 200 after recovery while the coordinator accepts writes and the configured disk budget permits admission. | On 503 check for shutdown, low free space or an uncertain write requiring recovery. A busy coordinator can delay the probe. |
| `GET /metrics` | HTTP 200 with Prometheus text. Requires an operator key when access is enabled. | Check authorization, broker storage and scrape duration. An overlapping scrape returns 503. |

Readiness is a check of current broker state, without a test write. When the disk reserve and usage limit are both zero, disk admission checks are disabled. With either enabled, low headroom can remove the single pod from Service endpoints, including routes for settlement. Alert early and expand the volume promptly. An authorized direct connection to the pod can still settle existing work while space lasts. Use liveness alone for automatic restarts.

## Forecast disk pressure

The Grafana dashboard shows current headroom and a 24-hour projection. The example Prometheus rule uses `predict_linear(spooltail_admission_available_bytes[6h], 86400) < 0` for 30 minutes. Check recent traffic, packing, stalled groups and dead letters before acting on the trend. A burst or a recent disk resize can distort it. The critical alert fires when less than 64 KiB remains for a minute. Check `spooltail_disk_limit_bytes` before expanding the PVC. A fixed limit still applies after expansion. Reusable SQLite pages appear separately as `spooltail_coordinator_reusable_bytes`.

## Smoke test

Start a disposable broker on an unused loopback port in a clean environment after [building the broker](quickstart.md). Leave the dashboard off.

```sh
SPOOLTAIL_DATA="$(mktemp -d)" SPOOLTAIL_LISTEN=127.0.0.1:22473 \
  SPOOLTAIL_REQUEST_LOG=1 ./target/release/spooltail
```

In another terminal, confirm that both probes succeed. Register a queue, publish one event and check for `spooltail_work_ready 1`.

```sh
base=http://127.0.0.1:22473
curl -fsS "$base/livez"
curl -fsS "$base/readyz"
curl -fsS -X PUT "$base/topics/jobs/work/workers"
curl -fsS -H 'Content-Type: application/json' \
  -d '{"task_id":"T7","event_id":"queued"}' "$base/topics/jobs/records"
curl -fsS "$base/metrics" | grep '^spooltail_work_'
```

Press Ctrl+C in the first terminal to drain. Wait for exit before reopening the directory.

## Configure monitoring

For an [HA writer](ha.md#monitor-recovery-copies), track `spooltail_ha_writer_epoch` and `spooltail_ha_recovery_milliseconds` across activations. The `spooltail_ha_replica_` series report `available`, `age_seconds`, `lag_offsets`, `copying` and `failures_total`. Availability means a verified receipt is recorded on the primary. Age and lag are -1 until then. Alert on a missing or stale receipt and on failed cycles. Include a restore drill in the operating schedule.

Use the [example Prometheus configuration](https://github.com/Relayna/relayna-spooltail/blob/main/deploy/monitoring/prometheus.yml) with the [alert rules](https://github.com/Relayna/relayna-spooltail/blob/main/deploy/monitoring/spooltail.rules.yml) beside it. Replace the sample target, CA and client certificate paths. Use a private HTTPS gateway that authenticates Prometheus, permits only `GET /metrics`, strips incoming authorization and supplies the operator key upstream. Keep that key out of scrape configuration and dashboard clients. Import the [Grafana dashboard](https://github.com/Relayna/relayna-spooltail/blob/main/deploy/monitoring/grafana.json) and choose the Prometheus data source.

Each scrape enumerates journal files, queues and stream scopes. Start with a 30-second interval and measure duration on your volume. Counts are live observations taken at different instants. No scrape creates a group, advances a cursor or claims work.

- **Request duration** uses `spooltail_request_duration_seconds_bucket`, `_sum` and `_count` with `transport`, `operation` and `result` labels. The operation is an HTTP route template or a known RPC name. Unknown routes map to `other`. Timing includes parked claims and ends at response headers. SSE, WebSocket and streaming RPCs report setup only. The result reflects the HTTP or initial gRPC status. Check client telemetry for failures later in a stream.
- **Work** covers [discoverable queues](api.md#queue-registration). Explicitly register each monitored topic and group when the dashboard is off. `spooltail_work_queues` shows how many are included. Ready, leased, delayed, expired and dead-lettered counts aggregate across groups. The oldest age is the maximum in milliseconds. A record can belong to multiple groups.
- **Stream lag** sums retained, uncommitted records across consumer scopes. `spooltail_stream_retention_gaps` counts scopes behind retention. Investigate a gap even when lag is zero. Follow the [reader recovery policy](delivery.md#resume-a-reader).
- **Storage** includes disk free, total and reserve bytes, journal sizes, archive backlog including hot records and frames recovered at startup. Alert on headroom before the [admission limit](storage.md#limit-disk-pressure).
- **Bridge** exposes `spooltail_bridge_unknown_outcomes` only with both the dashboard and service profiles enabled. Missing means the projection is unavailable. [Reconcile with the provider](dashboard.md#monitor-bridge-services) before retrying.

For p99 response time over five minutes, group by operation so long polls stay separate from publishes.

```promql
histogram_quantile(0.99, sum by (le, instance, transport, operation) (
  rate(spooltail_request_duration_seconds_bucket[5m])
))
```

## Export traces and request logs

Set `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:4318/v1/traces` to send batched OTLP HTTP/protobuf spans to a trusted local collector. This exporter accepts HTTP only. Use a sidecar or local collector for encrypted forwarding. Export is off by default. Send W3C `traceparent` to continue a caller trace. Set `SPOOLTAIL_REQUEST_LOG=1` for one JSON line per response on stderr, including the trace ID when tracing is configured. Startup and diagnostic messages remain plain text. Probes do not generate request telemetry.

The broker reports route templates, timing and status without raw request paths, event fields or authorization headers. Keep trace context free of secrets. Telemetry is best effort and can be dropped during collector outages or process failure. It provides no delivery receipts.

## Stop or upgrade

Pause producers and workers for a planned outage. Stop any [waiting standby](recovery.md#start-a-local-standby) first. SIGTERM and SIGINT start a drain. The broker stops accepting connections, ends task streams, releases parked claim requests with no work and lets admitted requests finish. The network drain budget is `SPOOLTAIL_DRAIN_SECS` (1–3600 seconds, default 20). A timeout produces a nonzero exit. Allow additional time for trace export and synchronous storage operations. The Helm chart adds ten seconds to the configured drain period. An unresponsive disk can still require intervention.

Draining does not wait for remote workers to finish an entire job or revoke issued leases. On reconnect, use the original event identity for uncertain appends, the original lease and result for ambiguous completions, and the last handled event ID for task replay. Follow [delivery and recovery](delivery.md) for stale leases and stream checkpoints.
