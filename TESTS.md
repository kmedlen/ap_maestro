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

The current package suite passed all 80 tests in 0.280 seconds inside a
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
