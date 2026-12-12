# Cold-start resource pressure

**Owner:** Daniel Urbonas

[Issue 62](https://github.com/Revenge-of-the-Fit/RecommendationModel/issues/62) ·
[Issue 63](https://github.com/Revenge-of-the-Fit/RecommendationModel/issues/63)

The audit below describes the baseline. The deployed control and production
comparison follow it.

## Anticipated risk

We used STRIDE to trace how a public recommendation request can create background
work. We followed the request through the gateway, both serving slots, the
preparation worker, user metadata, and the LLM. At each boundary, we checked what
the caller controls and which service resources it can cause us to use.

The main risk is denial of service. A caller can request many different user IDs.
Each request can create metadata and profile work that continues after we have
returned a fallback. That work shares a worker, database, and external services
with preparation for real signups.

```mermaid
flowchart LR
    caller["Caller / streaming product"] -->|"TB1: public HTTP; user ID is not authentication"| gateway["Gateway"]
    gateway --> blue["Blue API"]
    gateway --> green["Green API"]
    blue --> urgent["Per-process preparation queues"]
    green --> urgent
    blue --> logs["Request logging"]
    green --> logs
    logs -->|"Queues valid user IDs"| jobs["Shared preparation jobs"]
    urgent --> worker["Profile worker; shared preparation lock"]
    jobs --> worker
    kafka["Course Kafka"] -->|"TB2: event producer trust"| projection["Event validation and projection"]
    projection --> jobs
    worker -->|"TB3: external HTTP"| metadata["Course user metadata"]
    metadata --> descriptions["User descriptions"]
    descriptions -->|"TB4: paid provider; descriptions are user input"| llm["LLM preference interpreter"]
    llm --> profiles["Validated, cached profiles"]
    profiles --> blue
    profiles --> green
```

| STRIDE check | Finding |
| --- | --- |
| Spoofing | A positive user ID does not establish that the caller owns an account or that the account exists. |
| Tampering | Descriptions influence the preference profile. Constrained genre choices and response validation limit that influence, but do not prevent repeated work. |
| Repudiation | Request and provider records help reconstruct work. Asynchronous preparation and proxy addresses limit attribution to the original caller. |
| Information disclosure | Raw descriptions, addresses, headers, and provider responses stay on the VM. The audit exports aggregate counts. |
| Denial of service | Distinct IDs bypass per-user deduplication and can occupy resources needed by legitimate users. |
| Elevation of privilege | We did not identify a privilege-escalation path. The relevant capability here is spending service resources through an unauthenticated request. |

## What the code audit found

The gateway can try both backends within 550 ms. Each backend can wait up to
400 ms for preparation, but that wait does not cancel the job. The 1,024-entry
queue is local to each process. The shared preparation lock prevents concurrent
paid cache misses, but neither control limits total work across distinct IDs.

There are also durable entry points. Request logging queues valid user IDs, and
Kafka projection queues parsed user-bearing events, including recommendation
results. Limiting only the urgent queue would leave those paths open.

The worker can fetch metadata for 200 due users and interpret up to five profiles
per iteration. Missing metadata is retried with exponential backoff capped at
300 seconds. A metadata call has a ten-second timeout and a provider call has a
five-second timeout. Caching and the 2,000-character description limit reduce
work per profile, not the number of distinct profiles.

[Request path](src/services/recommendation.py) ·
[Worker](src/services/live_worker.py) ·
[Request persistence](src/storage/requests.py) ·
[Event projection and retry](src/storage/live.py)

## Telemetry analysis

The [audit](src/audit_cold_start.py) reads recommendation requests and metadata
fetches from the same half-open UTC window. Its default window is ten minutes,
ending five minutes before capture. Reads are capped at 40,000 request rows and
20,000 metadata-fetch rows, with a 30-second SQL deadline.

| Measure | Calculation |
| --- | --- |
| Missing-user lookups per 1,000 requests | Missing IDs in course user-metadata fetches started in the window, divided by retained backend requests, times 1,000. IDs are counted separately within a batch. |
| Cold-start fallback frequency | Completed HTTP 200 responses with `live_profile_pending`, `cold_start_profile_unavailable`, or `no_description_or_positive_history`, divided by retained backend requests. |
| Serving latency | Nearest-rank p50, p95, and p99 API latency, plus p95 for cold-start fallbacks and metadata fetches. |

The output includes the window, serving versions, row limits, observed time
bounds, HTTP/error categories, and unreadable counts. A rate is null when its
required telemetry does not bracket the window or contains unreadable records.
The [capture script](scripts/capture_cold_start.sh) also records both slots'
versions and request-log health.

We kept concise JSON summaries in Git. Full captures stay on the VM; each
summary records its archive path and SHA-256.

## Findings and interpretation

We captured production requests from **December 11, 07:28:58-07:38:58 UTC**.
The retained request and metadata tails bracketed the ten-minute window, with
no unreadable rows. All 3,284 retained responses were completed HTTP 200s:
3,271 used EASE and thirteen used a cached preference profile. They shared one
serving version, `6c6225654dda`.
[Aggregate baseline](verification/m4-security-before.json)

| Measure | Baseline |
| --- | ---: |
| Missing-ID lookups / requested user-ID lookups | 170 / 2,173 |
| Missing-user lookups per 1,000 retained requests | 51.77 |
| Cold-start fallbacks | 0 / 3,284 |
| Requests that attempted preparation | 0 / 3,284 |
| API latency p50 / p95 / p99 | 19.63 / 41.91 / 52.92 ms |
| Metadata-fetch p95 | 7.12 ms |

The worker made 576 user-metadata fetches: 560 returned HTTP 200 and sixteen
returned HTTP 400. Missing lookups were present, but this sample did not show
public requests waiting for preparation or falling back. The missing IDs may
come from background jobs and retries; they cannot be tied to these requests.
Repeated IDs count again when another fetch requests them; these are lookup
attempts, not 170 distinct people.
The evidence does not establish an attack or observed serving degradation.

Both slots' logging-health endpoints reported cumulative write failures
(673 on blue and eleven on green). The blue counters advanced by 2,528 accepted
and written records with no new failures between the two preflight captures.
That check covers the preflight interval, not the entire baseline window.
The baseline describes retained requests, not guaranteed complete public traffic.

Missing metadata alone would not prove an attack. Real new accounts, delayed or
rejected metadata, refreshes, and ordinary traffic bursts can produce the same
symptoms. Metadata fetches combine public, Kafka, and refresh work, so they cannot
be attributed one-to-one to requests. The denominator counts backend attempts;
a gateway retry can appear twice. API timings exclude gateway and network delay,
and proxy addresses do not reliably identify the original caller.

## Mitigation decision

We chose one public-preparation budget shared by both slots, starting at four
new preparations per 60-second fixed window. Exhausted requests use the
existing age-filtered fallback without waiting. Request logging and
recommendation-result events cannot bypass the budget. Signup, watch, and
rating preparation keeps its own background path.

This reduces the amount of work that public requests can create, whether
or not the audit finds an attack. The cost is slower personalization for some
legitimate cold users. The production comparison therefore measures
deferrals, fallback frequency, and latency together, rather than treating fewer
metadata calls as an improvement on its own.

## Implemented mitigation

[Admission](src/storage/live.py) checks and increments one SQLite budget
atomically across both API processes. Sharing a pending job does not spend
another unit. The budget survives restarts; clock rollback does not reset it.
Fixed windows can allow two bursts near a boundary.

The [worker](src/services/live_worker.py) consumes an admission before external
I/O, so a failed public attempt needs a new admission to retry. Exhausted
requests use the fast fallback. Request logging and new recommendation-result
events no longer queue work. Signup, watch, and rating jobs remain independent,
and background work gets a turn after every urgent job.

The [tests](tests/test_cold_start_budget.py) check the two-process bound, sharing,
window/restart behavior, migration, retries, and Kafka bypasses.
[Service tests](tests/test_first_request.py) check fast fallback and Kafka
progress after public exhaustion. Admission outcomes are also
[logged and tested](tests/test_api_logging.py).

## Production results and tradeoffs

We deployed both APIs and the consumer on December 11. Each slot passed six
age-safety probes with twenty distinct eligible movies and stored request
records. The weights, catalog, and unrelated ranking policies stayed unchanged.
The [receipt](verification/m4-security-rollout.json) records both serving
identities, image/source hashes, and verification results.

Six synthetic requests alternated between the live slots: four were admitted
and two deferred, all returning twenty movies. Deferred responses took 38.02
and 3.77 ms. One admitted response waited 406.08 ms. This verifies the shared
limit, not personalization quality for real new users.

The first rollout hit SQLite contention and failed storage-health verification
without promoting that candidate. Old blue's failed-write count rose from 673
to 676 during retries. We increased the background database wait from one to
ten seconds; public admission retains a 20 ms lock timeout.

Kafka restart replay made the first
[after sample](verification/m4-security-transition.json) unsuitable as the
main comparison. A temporary second consumer caught up without offset resets,
then drained and exited. One-consumer checks showed lag below 500 records per
partition and retained events under two seconds old. Five-minute graceful
shutdown now lets watch buffers drain before stopping.

The final [after window](verification/m4-security-after.json), **08:59-09:09 UTC**,
had 2,987 successful responses, 14.40 missing-ID lookups per 1,000 requests,
and p95 latency of 36.57 ms. All accepted writes persisted, forty readiness
checks passed, and Kafka cursors advanced without a restart. No ordinary
request attempted preparation or was budget-deferred. Both generic responses
had `no_description_or_positive_history`.
[Full before/after table](m4_report.md#security-analysis-and-mitigation)

The missing share of requested lookups rose from 7.82% to 12.72%, despite fewer
lookups overall. Job selection, traffic mix, delayed legacy refreshes, and the
database setting changed too. We cannot attribute the lower lookup rate or
latency solely to the budget, or conclude that attacks declined.

Public-only profiles can now wait for a qualifying event before refreshing.
The migration retains unprepared jobs with old Kafka priorities, including
older recommendation jobs; other legacy jobs need a new admission or event.
That protects capacity but can delay legitimate personalization. The quiet
sample cannot measure the cost of a cold-user burst. Forged Kafka events and
general HTTP floods are outside this control.
[Rollout and capture commands](DEPLOYMENT.md#m4-cold-start-admission-control)
