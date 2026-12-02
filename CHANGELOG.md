# Changelog

## Unreleased

## 0.0.7 - 2026-12-02

### Added

- Cancel queued and leased tasks through a durable cancellation request. The worker reports the final outcome.
- Inspect dead-lettered work and redrive it into its original work group.
- Configure per-service quotas and fair scheduling. Inspect queue depth, oldest ready age, expired leases, retry rates, and stream consumer lag.
- Use broker-managed stream group membership and partition rebalancing. Checkpoints from a previous owner are fenced after reassignment.
- Send feedback and watch status on a single WebSocket. The broker keeps durable feedback receipts and replays the original receipt for an identical retry.
- Seal feedback before publishing a result. If a newer update wins the race, the worker resolves it and retries the seal. The finalization ID survives broker restart and lease reassignment.

### Compatibility

- Use the 0.0.7 broker and Python client to access feedback sealing. Existing work that never seals feedback can continue to use ordinary completion.
- Keep feedback history available for the lifetime of a steerable task, including replacement worker attempts. A retention gap prevents sealing.
- External stores can deduplicate output writes using the finalization ID as an idempotency key.
