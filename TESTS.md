# AP Maestro Test Record

These results record completed checks, not continuous guarantees.
Timings reflect individual local runs.

The sections before "Durable Dispatch Verification" record the implementation
before durable dispatch was added. Keep those results as historical evidence;
they do not establish the new dispatch path's load or failure behavior.

## Passed: Worker Crash Recovery

Killed one of three workers with SIGKILL. The scheduler detected and logged
the disconnection within 0.16 seconds. The remaining two workers produced
reports. After restarting the original worker, it re-registered and all
three workers produced reports again.

## Passed: Scheduler Crash Recovery

Killed the scheduler with SIGKILL while three workers were connected.
All workers logged the disconnection and remained running. After the
scheduler restarted, all three reconnected automatically within 4.3 seconds.

SQLite integrity checks passed, earlier reports remained unchanged, and
a new collection produced three reports. Exactly one heartbeat was scheduled.

Limitation: the demo recreates its heartbeat at startup. This does not prove
recovery of arbitrary persisted jobs.

## Passed: Async Slow Handler

Ran two normal workers and one worker with a 15-second async delay per
signal. Sent three collection requests in a burst.

Both normal workers completed all requests promptly. The slow worker
completed requests in order after approximately 15, 30, and 45 seconds.
All workers stayed registered across 40 health checks, with no process
restarts or new disconnect logs. All nine expected reports were saved.

Limitation: this tested async waiting, not a blocked event loop,
sustained load, or bounded memory usage.

## Passed: Compose HTTPS/WSS

Ran the snapshot demo behind the TLS gateway. Verified that HTTPS and WSS
rejected untrusted certificates, incorrect hostnames, and invalid credentials.

Three workers connected through WSS and produced reports. After stopping
and restarting the gateway, all workers reconnected and produced another
complete collection. The scheduler had no published HTTP port.

Limitation: this used local demo certificates, not production certificates
or a production certificate-renewal process.

## Passed: Kubernetes Manifest Validation

Rendered both the HTTP/WS base and HTTPS/WSS overlay with kubectl kustomize.
Checked namespaces, replicas, selectors, Service routing, Secret references,
storage references, and readiness-probe Python syntax.

Confirmed that the TLS overlay preserved the base configuration while
changing the worker URL to WSS and adding the matching ingress.
README shell examples passed syntax checks.

Limitation: nothing was deployed to a Kubernetes cluster. Storage,
certificate handling, ingress, and Pod replacement remain unverified there.

## Follow-up Test Checklist

- [x] Blocking handler: stall a worker's event loop and check disconnect
  detection and recovery.
- [x] Sustained load: measure latency and sampled container memory while a
  finite backlog grows and drains. Buffer saturation and long soaks remain unverified.
- [x] Network interruption: cut connectivity while containers remain running
  and verify reconnection.
- [x] Storage failure: simulate a full disk or unavailable report volume
  and check how errors surface.
- [x] Persisted-job recovery: verify a custom schedule survives a scheduler
  crash without startup code recreating it.
- [ ] Kubernetes runtime: verify storage, ingress, TLS, and Pod replacement
  on a real cluster.

## Saved Runtime Evidence

The runtime test containers were stopped and their data volumes preserved.

- Worker crash: multi-scheduler-failure-demo
- Scheduler crash: multi-scheduler-scheduler-recovery
- Async slow handler: multi-scheduler-slow-handler
- Compose TLS: multi-scheduler-tls-demo
- Blocking handler: multi-scheduler-check-blocking
- Network interruption: multi-scheduler-check-network
- Read-only report storage: multi-scheduler-check-readonly
- Full report filesystem: multi-scheduler-check-diskfull
- Sustained traffic: multi-scheduler-check-load
- Custom persisted job: multi-scheduler-persisted-job-seed and
  multi-scheduler-persisted-job-restore; volume multi-scheduler-persisted-job_data

Runtime validators were temporary; these scenarios are not yet committed
as repeatable automated integration tests.

## Additional Verification

Run started: 2026-12-07T17:32:11.535131+00:00.

### Unavailable: Kubernetes runtime

kubectl config get-contexts returned no configured contexts. No cluster was provisioned
or modified. Multi-node shared storage, live ingress/TLS, and Pod replacement still
require a target cluster.

### Passed: Blocking handler

A 55-second time.sleep() stalled one worker. Normal workers still produced reports; the
scheduler removed the blocked connection after 39.47 seconds. The worker reconnected
without a process restart and produced a later report. A blocked handler can lose its
registration while application code continues running; use nonblocking async work or
offload blocking work.

### Passed: Network interruption

Detached one running worker from the isolated Docker network. Its connection was removed
after 39.35 seconds; the remaining workers continued producing reports. Reattaching the
network restored all three workers within 0.06 seconds without restarting the isolated
worker. This is a Docker network-loss check, not a WAN or packet-loss benchmark.

### Passed: Read-only report storage

Mounted one worker's report volume read-only. The write error appeared in logs, the
worker exited nonzero, and the scheduler removed it while the other workers produced
reports. Restoring writable shared storage and replacing the worker restored collection.
The accepted request still returned HTTP 202 and its failed report was not replayed.
This verifies failure visibility and manual recovery, not automatic write retries or
durable delivery.

### Passed: Full report filesystem

Filled a worker-only 64 KiB tmpfs before writing its report. The write error appeared in
logs, the worker exited nonzero, and the scheduler removed it while the other workers
produced reports. Restoring writable shared storage and replacing the worker restored
collection. The accepted request still returned HTTP 202 and its failed report was not
replayed. This verifies failure visibility and manual recovery, not automatic write
retries or durable delivery.

### Passed: Sustained traffic and backlog

Sent 180 signals at 6/second for 29.84 seconds with two normal workers and one
0.25-second async handler. All 540 expected reports arrived; all workers stayed
registered. HTTP p95 was 0.005 seconds; maximum normal-worker snapshot delay was 0.001
seconds and slow-worker delay was 15.901 seconds. Sampled container memory baseline/peak
MiB: {"scheduler": 61.27, "slow_worker": 56.21} / {"scheduler": 64.05, "slow_worker":
61.66}. The backlog grew and drained. This short run does not establish a safe long-term
arrival rate, a memory bound, or behavior when socket buffers saturate.

### Passed: Custom persisted-job crash recovery

Saved a custom date-triggered os:mkdir job to SQLite, SIGKILLed its scheduler process
before the due time, then started a fresh process on the same volume. The fresh process
found and executed the existing job without calling add_job, removed the completed
one-shot job, and passed SQLite integrity checking. This does not prove exactly-once
execution if a crash occurs during a job.

### Passed: Package test suite

Ran 54 tests in 0.119s. Ran the existing unittest suite inside the built image with
network access disabled, a read-only root filesystem, and temporary /tmp storage. No
test dependencies or package extras were added.

## Durable Dispatch Verification

Verified: 2026-12-07T19:50:33+00:00.

At the durable-dispatch stage, the package suite passed all 80 tests in 0.280 seconds inside a
read-only Docker container with networking disabled and temporary /tmp storage.
The new checks cover transactional persistence, duplicate IDs, rollback, legacy
broadcasts, worker/session-bound acknowledgements, interrupted sends, restart
recovery, existing-table preservation, handler results/errors, acknowledgement
timeouts, and the authenticated inspection endpoint's response contract.

### Passed: Completed executions

Three real workers saved reports and acknowledged completion; SQLite records include the
original payload and report paths. Collection=4368ed36-7697-4a66-a312-0622df006c62

### Passed: Inspection API

Authenticated GET returned execution records; missing credentials returned 401, an
unknown UUID returned 404, and malformed UUID returned 422.

### Passed: Mixed-version workers

A worker registering without dispatch.v1 was recorded failed without receiving an
envelope; three upgraded workers completed the same request.

### Passed: Failed report write

The worker acknowledged its read-only filesystem error before exiting. The database
retains failed status, error text, and the original request; other workers completed.
Collection=759f9520-616c-48ac-bac4-c4ea00a2db9a

### Passed: Worker interrupted before acknowledgement

A worker wrote its report but was SIGKILLed before returning/acknowledging. Its
execution became unknown rather than failed; the saved request remains inspectable.
Collection=c0893868-1e64-493f-ac40-5cdc799433b8

### Passed: Scheduler crash and preserved history

After scheduler SIGKILL/restart on the same SQLite volume, its pending execution became
unknown. Earlier completed, failed, and unknown records were unchanged. No automatic
retry occurred. Collection=8cfddc4f-8d27-44e0-8a9a-04329055c9a5

### Passed: Post-restart collection and integrity

All three current workers completed a new collection after recovery, and SQLite
integrity_check returned ok. Collection=d87fdccd-2c12-4f6c-9aa3-2dcae84caed9

### Evidence and limits

The isolated Compose project is multi-scheduler-durable-dispatch. Its containers
are stopped; its scheduler-data and demo-reports volumes are preserved.
The runtime validator remains temporary, not a committed integration test.
Regression tests are saved in tests/test_dispatch.py and the affected existing
test modules. No Git commit was made.

No automatic retries, execution deadlines, or retention cleanup were added.
A report may exist even when its acknowledgement was lost and its execution
is unknown. A surviving connection's valid late acknowledgement may resolve
that uncertainty. These checks do not prove exactly-once execution, durable
throughput, buffer-saturation behavior, or live Kubernetes deployment.

## Bounded Retry Verification

Verified: 2026-12-07T20:24:24+00:00.

The initial package suite passed 99 tests in 0.693 seconds. An additional
fault check then exposed the partial-batch claim failure recorded below.
After correction, the full suite passed 100 tests in 0.757 seconds, including
the new two-worker regression and updated single-claim failure test.

The suite covers retry policy validation, delay enforcement, exhaustion,
attempt-ID checks, reconnect waiting, restart reconciliation, schema/row
preservation, lifecycle cleanup, snapshot recognition, optional inspection
fields, and partial-batch claim failures. The container had networking disabled
and a read-only root filesystem with temporary /tmp storage.

The six container scenarios below ran before the per-claim correction. After
that correction, the full suite and isolated batch-failure check were rerun.
Correction verified: 2026-12-07T20:29:03+00:00.

### Passed: Default compatibility

With retries disabled, a handler failure still exits its worker after one attempt.
Inspection responses contain no retry-only fields.
Collection=529b5ab3-34a5-4512-861d-e06a0e2e3d19

### Passed: Eventual success

One worker failed twice and completed on attempt three with unique attempt IDs and
respected retry delays. Other workers ran once. All three reports were saved.
Collection=29644aaa-5abb-481b-ab35-b3a8a5acdbd2

### Passed: Exhaustion

Read-only report storage failed exactly three times, then remained failed/exhausted
without a fourth attempt. The v2 worker stayed connected without restarting.
Collection=a6bff397-173b-4253-908f-baf0f0bd1433

### Passed: Unknown outcomes remain opt-in

A worker was killed after writing a report but before acknowledgement. Its unknown
outcome was not retried, even after the same worker ID reconnected.
Collection=470b3794-1b36-47c6-a187-04298a6ac386

### Passed: Opted-in unknown recovery

No attempt was consumed while the assigned worker was offline. After its stable ID
reconnected, attempt two completed using the existing report, preserving report bytes
and modification time. Collection=3558006c-20b2-45e0-a7d6-a8c2ed43a7bf

### Passed: Scheduled retry survives scheduler crash

A saved failed attempt and policy survived SIGKILL. After restart, attempt two completed
without recreating the request; prior history and default responses were unchanged, and
SQLite integrity_check returned ok. Collection=e1861b6b-f613-42ce-b458-d731654a63a4

### Passed after correction: Partial database failure in a multi-worker retry batch

The initial check prepared two failed executions for retry. The first retry
claim committed; the second claim raised a simulated database error. Processing
exited before sending the first committed attempt, leaving it pending while its
connection remained live.

The correction logs and skips an individual failed claim, then sends the other
successfully committed attempts. The updated fault check confirmed that:

- The first committed retry was sent despite the second claim's database error.
- The failed claim consumed no additional attempt and remained scheduled.
- Removing the fault let the second worker retry on the next pass.
- The first worker was not sent a duplicate retry on that pass.
- Both executions accepted their current attempt acknowledgements and completed.

A deterministic regression test in tests/test_dispatch.py covers this sequence.
The single-claim failure test verifies logging without incrementing or sending.

### Evidence and limits

The Compose project is multi-scheduler-bounded-retries. Its containers are
stopped; its database and report volumes are preserved. The partial-batch
check ran separately in an ephemeral, network-disabled, read-only container
using an in-memory database. Runtime validators remain temporary.

Default dispatch still uses one attempt and preserves its response shape.
Retries require the caller's idempotence assertion. Unknown-outcome retries are
explicitly enabled and can duplicate completed work. Worker IDs must remain
stable; waiting for a missing worker is not bounded by the attempt count.
Execution deadlines, retention cleanup, exactly-once execution, long-duration
load, and live Kubernetes runtime remain outside this verification.

## Execution Deadline Verification

Verified: 2026-12-07T20:54:16+00:00.

The current package suite passed 123 tests in 1.048 seconds in a network-disabled
Docker container with a read-only root filesystem and temporary /tmp storage.
Earlier verification sections describe their respective implementation stages.

The new regressions cover invalid and unrepresentable timeouts, transactional
policy/deadline writes, live-connection expiry, retry opt-in, per-attempt budgets,
fresh retry deadlines, valid late acknowledgements, stale attempt IDs, terminal
outcome preservation, restart behavior, reconstruction for explicitly timed
policies, expiry-write rollback, schema/row preservation, and optional API fields.
Default response-shape and existing retry regressions remain in the full suite.

### Passed: Expiry with a live worker

A one-second deadline became unknown while the async-delayed worker remained registered
and its process stayed running. No retry occurred.
Collection=e91fa411-93c4-4bd7-bd54-65805690e1e9

### Passed: Late completion preserves deadline evidence

The same worker later acknowledged success without being cancelled or restarted. Its
result was accepted for the current attempt, and both inspection/history retained
timed_out_at. Collection=e91fa411-93c4-4bd7-bd54-65805690e1e9

### Passed: Remaining budget does not imply unknown retry

Even with max_attempts=2, deadline uncertainty was not retried while retry_unknown
remained false. A valid late result completed the original attempt.
Collection=7b9ef041-bf81-485c-9f60-c4282a231c91

### Passed: Opted-in retry receives a fresh deadline

Attempt one timed out; attempt two received a new ID and full three-second deadline. The
stale first acknowledgement did not complete attempt two. The second attempt completed
using the same report bytes and modification time. Other workers ran once.
Collection=8e9d1a6f-d801-4c01-9047-f909fa37be73

### Passed: Expired deadline survives scheduler downtime

A pending request crossed its saved deadline while the scheduler was stopped. Startup
recorded deadline expiry before generic restart interruption, preserving the original
deadline and timeout policy. Collection=2a38a50b-0f98-4c82-a862-94b45e181e43

### Passed: Post-restart collection and database integrity

After replacing the deliberately held test fixture, all three workers completed a new
timed collection. SQLite integrity_check returned ok.
Collection=254cd341-16e6-42d7-bd69-77d1f47c6e29

### Evidence and limits

The isolated Compose project is multi-scheduler-execution-deadlines. Containers
are stopped, and scheduler-data and demo-reports volumes are preserved. The
runtime validator is temporary; regression tests are saved in tests/test_dispatch.py
and tests/test_auth.py. No Git commit was made.

Deadlines are opt-in and apply per recorded attempt, including network and worker
queueing. Polling occurs once per second and may be delayed by the event loop or
database. A timeout records uncertainty; it does not stop worker code or turn
dispatch() into an execution-waiting call. A valid late result can resolve the
current attempt while retaining its timeout marker. A retry requires the existing
policy and idempotence assertion, and retrying unknown work can duplicate effects.
Waiting for a missing worker before a retry is not bounded by this deadline.

The scheduler-downtime check deliberately replaced its held test worker after
observing startup expiry, to restore the fixture. That replacement was a test
cleanup action; the deadline itself did not cancel or restart the worker.
Long-duration load, live Kubernetes runtime, retention cleanup, and exactly-once
execution remain outside these checks.

## Passed: Repeatable Package and Container Test Runner

Verified locally on 2026-12-07 with Python 3.12 and Docker Compose.

```sh
uv run --no-project --isolated --python 3.12 python -B tests/run_all.py
```

The installed-package suite passed all 123 tests with networking disabled, a
read-only root filesystem, and temporary /tmp storage. The saved integration
suite in tests/integration/test_recovery.py passed all ten scenarios:

| Test | How it passed |
| --- | --- |
| Worker crash recovery | SIGKILL was detected and logged; two workers continued, then all three completed after restart. |
| Scheduler crash and history | Completed history survived; interrupted work became unknown; a fresh collection completed and SQLite integrity was ok. |
| Transient handler failure | Two failures preceded success on attempt three; attempt IDs and retry delays were verified. |
| Permanent report write failure | Read-only storage exhausted three attempts, saved errors, and left the worker running without further retries. |
| Unknown outcome by default | Killing a worker after its report write recorded unknown without retry; the report stayed unchanged after reconnection. |
| Opted-in unknown retry | Retry waited for the original worker, then completed using the existing report bytes and modification time. |
| Connected-worker deadline | Expiry recorded uncertainty while the worker stayed connected; late completion preserved timeout evidence. |
| Fresh deadline and stale acknowledgement | Attempt two received a fresh deadline and ID; the old acknowledgement did not complete it; report reuse was verified. |
| Scheduled retry across restart | A due retry and its earlier attempt history survived scheduler SIGKILL and restart; SQLite integrity was ok. |
| Deadline across downtime | Startup recorded the expired saved deadline; a subsequent timed collection completed and SQLite integrity was ok. |

The runner built one uniquely tagged image and used a separate Compose project
for each scenario. It published no host ports and removed its own containers,
networks, volumes, and image afterward. Earlier manually preserved demo volumes
were not used. Test fixtures and this record remain outside src/.

The pull-request workflow invokes the same command on Ubuntu 24.04. It has not
been executed on GitHub in this session. TLS, network partitions, longer load,
and live Kubernetes remain separate from these ten automated scenarios.

The initial local uv download failed with an UnknownIssuer certificate error.
Using the system certificate store allowed provisioning and the full test run;
no certificate checks were disabled.

## Execution Record Retention

Added real SQLite regressions for expiry of completed, failed, unknown, and empty
dispatches; preservation of recent updates and the exact cutoff boundary; pending
work and offline retries; whole-dispatch preservation; deletion of related rows;
legacy/job table preservation; ID reuse; and rollback of a failed cleanup.
Background-loop tests cover immediate/hourly cleanup, disabled retention, and
continued retry processing after cleanup errors. Configuration tests cover the
seven-day default, custom positive whole days, None, and invalid values.

Verified on 2026-12-07 using:

```sh
uv run --no-project --isolated --python 3.12 python -B tests/run_all.py
```

All 134 package tests passed in 1.222 seconds, including the 11 new retention
regressions. All ten container integration scenarios passed in 109.666 seconds.
The runner completed cleanup successfully. Python syntax and git diff --check
also passed. Run ID: 6e5f1599ea5042fb93b8e22d31605556.

## SQLite Backup and Restore

The saved integration test creates an online SQLite backup containing a completed
retried dispatch, an interrupted timed dispatch, and a custom persisted date job.
It copies the backup out of the source container and restores it into a separate
Compose project with independent SQLite and report volumes, with all target
services stopped while restoring.

Assertions cover backup/restored database integrity and foreign keys; preserved
completed history, attempt IDs, retry policies, and deadlines; expiry of pending
work after downtime; absence of post-backup requests and source report files;
execution/removal of the persisted one-shot job; and a fresh three-worker
collection after restoration. The source stays stopped during target recovery.

Verified on 2026-12-07 using:

```sh
uv run --no-project --isolated --python 3.12 python -B tests/run_all.py
```

All 134 package tests passed in 1.362 seconds. All eleven container integration
tests passed in 168.324 seconds, including the separate-project restore test.
The restored custom job executed once and was removed from the schedule; saved
history matched, the original overdue deadline was preserved, startup recorded
its expiry, and a fresh collection produced three reports. Integrity and foreign
key checks passed for the backup and restored database. The runner completed
cleanup successfully. Run ID: 212734913a0f4a919e47ad77fcd11408.

This proves the controlled recovery scenario, not automated backups, cross-version
restore compatibility, report-file recovery, or exactly-once external effects.

## Development Packaging and Release Verification

The release verifier builds a source archive and a wheel from a temporary copy,
checks that tests and TESTS.md are excluded, and checks the optional dev metadata.
It installs each artifact in a separate clean Python 3.12 environment, verifies
that the package loads from that environment with SQLite as the default and no
optional PostgreSQL driver, runs a minimal scheduler/dispatch lifecycle, and
runs the existing package tests against each installation.

Verified on 2026-12-07 using:

```sh
UV_SYSTEM_CERTS=true uv run --no-project --isolated --python 3.12 python -B tests/verify_distribution.py
```

The source archive and wheel both excluded tests and TESTS.md. Each artifact
installed into a separate clean environment, passed the SQLite smoke check, and
passed all 134 package tests (268 tests across the two installations). Optional
dev metadata was present, while build and psycopg were absent from both default
installations. The `[dev]` environment built both artifacts using the uv installer.
Existing locked dependency versions were preserved; only build, colorama,
packaging, and pyproject-hooks were added. Syntax and git diff --check passed.
Builds and installations occurred in temporary directories; the existing checkout
virtual environment and generated package metadata were not modified.

## Optional PostgreSQL Storage

The release verifier's --postgres mode starts a disposable PostgreSQL 17 server,
verifies that each default artifact installation still uses SQLite without a
PostgreSQL driver, then installs the postgres extra and runs seven backend checks
against each artifact. Each test uses its own schema in the runner-owned database.

Coverage includes a custom persisted job across scheduler restart; acknowledgements
and duplicate/batch rollback; retry budgets, fresh deadlines, and stale attempt IDs;
startup expiry and valid late results; retention with active-work preservation;
cleanup rollback; and rollback after terminating an active database session.
Package tests also verify useful missing-driver errors without exposing credentials
and preservation of unrelated import failures.

Verified on 2026-12-07 using:

```sh
UV_SYSTEM_CERTS=true uv run --no-project --isolated --python 3.12 python -B tests/verify_distribution.py --postgres
```

The wheel installation passed 136 package tests in 1.331 seconds and seven
PostgreSQL tests in 2.853 seconds. The source-archive installation passed 136
package tests in 1.340 seconds and seven PostgreSQL tests in 2.731 seconds:
286 tests across both installations. Artifact exclusion, optional-dependency
metadata, default SQLite smoke checks, and absence of PostgreSQL drivers from
base installations also passed. Existing locked versions were preserved; only
psycopg and psycopg-binary 3.3.9 were added. The disposable PostgreSQL container
ap-maestro-postgres-2f78148395514e04bb290f7ef766d112 and its data were removed.
Syntax and git diff --check passed. No existing demo database was used.

This does not establish multiple-scheduler coordination, automatic SQLite data
migration, PostgreSQL failover, PostgreSQL backup/restore, or a server-version matrix.


## Metroid Workflow Demo — Verification

Passed 151 package tests both locally and in the installed-package Docker image.
Coverage includes targeted dispatch, authenticated upgrade routes, ordered result
passing, missing-worker resume, terminal failures, observer fan-out, and atomic
duplicate-safe Samus updates.

The first Docker integration run passed 14 of 15 tests: all 11 snapshot recovery
checks and the new upgrade chain, scheduler-restart resume, and dynamic-observer
scenarios. The lost-apply-acknowledgement scenario could not start its injected
fixture because that worker lacked PYTHONPATH=/app. The test-only override now
supplies that environment variable. Reverification of that scenario is pending.
Run-owned containers, volumes, networks, and the temporary image were cleaned up.

Both HTTP and TLS Compose configurations validate; both Kubernetes overlays
render. Kubernetes cluster runtime has not been tested for this demo.
