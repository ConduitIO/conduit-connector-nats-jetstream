# Certification audit against the catalog bar

Audited 2026-12-08 at `e2a13b7` (main after #218), against real servers: `nats:2.10.20`, `nats:2.9.25`, `nats:2.8.4`
and a 3-node 2.10.20 cluster (`test/docker-compose.yml`). The bar is the one in Conduit's v0.23 catalog plan and
"certify Snowflake and ClickHouse": SDK v0.18.1, acceptance suite v2 against the real system in CI, an
external-state catalogue with one named test per case, a kill -9 test, a benchi baseline, documented delivery
semantics, and the rules in Conduit's `CLAUDE.md` (no loss, fail closed, coded errors).

## Result of the audit run

`go test -race --tags=integration ./...` with the compose stack up and `NATS_CLUSTER_URL` set: 395 tests passed,
0 failed, 27 skipped. The skips are the memory-storage variants of the snapshot-restore cases (a memory stream
cannot be snapshotted on a single node), `TestRead_RetentionChangedWhileRunning` on 2.9 (refuses the change),
`TestBench_VerifyOverhead` (needs its env var) and the kill -9 helper (runs only as a subprocess). The
`TestSource_Open_ResumeAtPosition*` flake from the inventory belongs to the pre-#218 source; it no longer exists.

## What already meets the bar

The source (limits retention, position as the only state, `verify` on every fetch) has its design review, an
external-state catalogue with a named real-server test per case (stream deleted, recreated, restored, truncated,
server restart, half-open, permissions revoked, leader step-down), a SIGKILL test
(`TestSource_Kill9_ResumesInOrder`), property tests (nightly), upgrade tests, and 18 `// guard:` markers.
Acks are not used on the source (`AckNone` ordered consumer), so there is no upstream ack to give early
(invariant 1); the position is Conduit's.

## Gaps

Severity: LOSS = a record is acked and not delivered; LIVE = the pipeline hangs or stops without a code (no loss);
BAR = a certification item that is missing.

| ID | Gap | Class | Status |
| --- | --- | --- | --- |
| N-1 | `acceptance_test.go` calls `sdk.AcceptanceTest` (suite v1). The bar is `AcceptanceTestV2`. | BAR | PR: acceptance v2 |
| N-2 | The destination publishes with `nats.Context(ctx)` and no deadline. Against a paused server (`docker pause`, TCP alive, no traffic) `Write` was still blocked after 90 s: the pipeline stalls with no error and no code. No record is acked, so nothing is lost. | LIVE | PR: destination hardening (`ackTimeout`) |
| N-3 | `Open` registers a reconnect handler that assigns `d.writer` and the `err` variable of `Open` from the NATS callback goroutine while `Write` reads `d.writer`. A failing `NewWriter` there would leave a nil writer and panic the next `Write`. The JetStream context survives a reconnect, so the handler is not needed. The race detector did not flag it in a 3000-record restart run, so the PR carries no failing test for this item. | LIVE | PR: destination hardening |
| N-4 | Destination errors are `publish sync: ...` strings with no stable code. | BAR (errors are API) | PR: destination hardening |
| N-5 | The destination has one test that writes one record. No test for: stream deleted (probe: loud, `n=0`), stream full with `discard new` (probe: loud, `n` counts the stored records only), server restart mid-write (probe: 3000 of 3000 stored, in order), paused server (N-2), ordering. | BAR | PR: destination hardening |
| N-6 | No kill -9 test for the destination. | BAR | PR: destination kill -9 test |
| N-7 | A publish whose PubAck is lost (timeout, connection drop) is reported as failed and sent again after a restart: a duplicate. At-least-once, not loss. Setting `Nats-Msg-Id` from the record position was considered and rejected: positions are not unique across sources or pipelines, and the stream's duplicate window would silently drop a distinct record that shares a position, which is loss. The destination declares `IdempotenceNo` to the acceptance suite. | none (declared) | README + acceptance claim |
| N-8 | No committed benchi configuration or recorded run. | BAR | Not started (see report) |
| N-9 | README says the destination "only supports synchronous message sending" and states no delivery semantics. | BAR | PR: destination hardening |
| N-10 | Module path, goreleaser, CODEOWNERS, PR template, publish workflow and README links still say `conduitio-labs` after the transfer. | BAR | Not started |
| N-11 | The `// guard:` markers have no mutation gate in this repo. | BAR | Not started |

No loss path was found in the source or the destination. N-2 and N-3 are the only defects in the destination;
both fail closed or are removed by the PR that addresses them.
