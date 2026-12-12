# Deployment

For the current two-model deployment, use [M3_DEPLOYMENT.md](M3_DEPLOYMENT.md).
The single-API restart/update commands below describe the earlier M1/M2 deployment;
they must not be used to update the active M3 model server.

## Decisions cold start (issue #21)

The API uses OpenAI SDK 3.26.0 and `POST /v1/decisions` with `gpt-6-luna`.
Keep `OPENAI_API_KEY` in the existing private environment configuration.
Only genre questions relevant to the descriptions are sent; named-film/implicit
preferences use two genre-choice questions. Original description text drives the
local text ranker. No catalog or generated summaries are sent/required.

Profiles are cached by normalized descriptions, prompt, model, and interpretation
schema. Descriptions are whitespace-normalized and capped at 2,000 characters per
field. Existing prepared profiles remain usable while the new version refreshes.
Users with supported positive history and users without descriptions need no LLM call.

Signup events continue to queue preparation. An unprepared cold request wakes the
same single background worker and shares any existing job for that user. It waits
at most `COLD_START_WAIT_SECONDS` (default 0.4), within
`RECOMMENDATION_BUDGET_SECONDS` (default 0.5 from HTTP arrival). On timeout or failure
it returns the existing fallback; background work may finish for the next request.
`PROFILE_QUEUE_SIZE` defaults to 1024. Provider/metadata retries remain outside HTTP
waiting. Cached profiles and exclusions are reused immediately.

## M4 cold-start admission control

The [shared budget](M4_SECURITY.md#implemented-mitigation) defaults to four new
public preparations per 60 seconds across both slots. `PUBLIC_PREPARATION_LIMIT`
and `PUBLIC_PREPARATION_WINDOW_SECONDS` configure it through the shared API
environment. Both slots must use the same settings and events volume.

Capture the baseline before deploying:

```bash
bash scripts/capture_cold_start.sh > "$HOME/m4-security-before.json"
```

Use the [two-slot workflow](M3_DEPLOYMENT.md): update `kafka`, then the inactive
API, verify it, switch traffic, and update the former primary. All three must be
upgraded. Preserve model weights, volumes, private configuration, and any
image-only safety or fairness changes. Run the existing
[safety probes](scripts/probe_content_filter.py) and persisted-request checks
before switching; record both serving identities and the rollback image tags.

Production uses `STORAGE_BUSY_TIMEOUT=10` in the private environment for
background writes; public admission has its own 20 ms SQLite lock timeout.
Allow the large profile-cache reconciliation to finish before promoting a slot.
Kafka's five-minute shutdown grace drains buffered watches. Check processing
offsets and retained timestamps after restart; do not reset offsets to skip replay.

Once both slots and ingestion are verified, observe ten minutes and allow five
minutes for ingestion. Select that same-length UTC window for the after capture:

```bash
bash scripts/capture_cold_start.sh --require-budget \
  --start "$START_UTC" --end "$END_UTC" > "$HOME/m4-security-after.json"
```

Compare lookup rate, fallbacks, deferrals and latency with their coverage and
logging counters. The [report](M4_SECURITY.md#production-results-and-tradeoffs)
records the actual rollout and comparison. Full capture JSON stays on the VM.
If verification fails, retain the verified serving slot and roll back using the
saved images. Additive database fields need not be removed, but old workers
remove the admission protection.

## Earlier single-API workflow

After uploading a reviewed revision, rebuild only the API with
`docker compose --project-name recommendationmodel up -d --build --no-deps api`.
This avoids rerunning fixed-M0 provisioning and preserves the named volumes.
Check readiness and run the two commands below inside the API container:

```bash
python scripts/benchmark_decisions.py --output /app/state/events/issue21-decisions.json
python scripts/check_first_requests.py --count 10 --output /app/state/events/issue21-first-requests.json
```

The first command makes 14 small paid calls using synthetic descriptions; the second
probes existing unprepared production users and reports first/later responses from
the request log. Its localhost timings exclude the course-to-VM network delay.
The benchmark reports token usage and latency; the HTTP check reports first/later
response timing, personalization, and fallbacks. Save generated reports outside Git.

Docker Compose provisions the verified catalog and model, then runs the API on port `8082`.
Named volumes preserve the model, catalog, cold-start cache, event logs, live profiles, and worker state.

## Start

The VM needs Docker Engine with the Compose plugin. Connect over SSH, then run:

```bash
ssh <user>@<VM-address>
git clone https://github.com/Revenge-of-the-Fit/RecommendationModel.git
cd RecommendationModel
```

Set up the course tunnel using the [course script](https://raw.githubusercontent.com/mlip-cmu-online/lab-kafka/main/connect-kafka):

```bash
curl -fsS https://raw.githubusercontent.com/mlip-cmu-online/lab-kafka/main/connect-kafka -o connect-kafka
bash ./connect-kafka kafkatunnel@128.2.24.239 9092
```

Use the tunnel and Kafka passwords from Canvas when prompted. The script starts a
background SSH tunnel on port `9092` and writes a private `~/.config/mlip-kafka.conf`.
The tunnel must be running on the VM that runs Docker.

Create a private `.env` in the checkout with the team OpenAI key and the **absolute**
configuration directory generated above:

```dotenv
OPENAI_API_KEY=<team key>
KAFKA_CONFIG_DIRECTORY=/home/<user>/.config
```

Then start:

```bash
chmod 600 .env
APP_REVISION="$(git rev-parse HEAD)" docker compose up -d --build
```

The Docker Kafka service can read the private configuration before dropping privileges.
Keep `.env` and `mlip-kafka.conf` outside Git. Port `8082` must be reachable by the course server.

The first start downloads the catalog and trains the model. Later starts reuse the model volume.
`RETRAIN_MODEL=1` rebuilds from the fixed M0 dataset. For recent production data,
use the update command below.

## Our existing VM

The shared deployment is already configured at `/home/production`. It is an exported
checkout, so it has no `.git` directory; its private `.env` supplies `APP_REVISION`.
From a teammate account, start the existing deployment with:

```bash
ssh <andrew-id>@CMU-ONLINE-MLIP-VM02.ANDREW.CMU.EDU
cd /home/production
sudo docker compose --project-name recommendationmodel up -d --no-build --no-recreate
```

This reuses the existing images and state. To build a source update already copied into
this directory, use `up -d --build` and set `APP_REVISION` to that source's commit.
The existing tunnel and private configuration are shared team setup; a new login alone
does not replace them.

## Verify

```bash
docker compose ps
curl -fsS http://localhost:8082/health/ready
curl -fsS http://localhost:8082/recommend/1
docker compose exec api cat /app/models/artifact-manifest.json
docker compose exec api printenv APP_REVISION
```

The manifest revision describes model provisioning. `APP_REVISION` describes the API
deployment; the saved verification also checks the API source and model fingerprints.

Also test `http://<VM-address>:8082/recommend/1` from outside the VM. Allow inbound TCP
port `8082` in the VM firewall if required.

Example for our VM:
```bash
curl.exe -i http://CMU-ONLINE-MLIP-VM02.ANDREW.CMU.EDU:8082/health/ready
curl.exe -i http://CMU-ONLINE-MLIP-VM02.ANDREW.CMU.EDU:8082/recommend/1
```

To confirm profile state survives container replacement:

```bash
docker compose exec api sh -c 'echo ok > /app/state/profiles/persistence-check'
docker compose up -d --force-recreate api
docker compose exec api cat /app/state/profiles/persistence-check
```

On our configured VM, use `sudo docker compose --project-name recommendationmodel`
and add `--no-build --no-deps` to `up` when replacing only the existing API image.
Replacement currently interrupts serving while resources load (about 48 seconds in
the October 11 check). Real request/profile/cache checks are saved in [verification](verification/README.md).

## Update or stop

```bash
git pull --ff-only
APP_REVISION="$(git rev-parse HEAD)" docker compose up -d --build
docker compose down
```

`docker compose down` keeps the named volumes. Do not add `--volumes` unless the stored state
should be deleted.

## Storage format and recovery

Schema 7 stores large request-log and metadata-fetch JSON as tagged zlib BLOBs.
Small records remain TEXT. Readers support both forms; JSONL/evaluation exports
decode them back to the original JSON. Kafka events, timestamps, user/movie IDs,
ratings, metadata snapshots, profile provenance, LLM usage, and live summaries are
preserved. Rebuild API, Kafka, and storage-maintenance together for this change:
schema-6 code cannot read the new compressed records. SQL scripts that read these
two `record_json` columns must use `storage.payloads.load_json` instead of
`json.loads`. SQL JSON functions cannot operate directly on compressed BLOBs.

To convert the existing history, first build all three images while serving
continues. Then stop all three services. With them stopped, run the new API image:

```bash
docker compose --project-name recommendationmodel run --rm --no-deps --user 0 \
  --entrypoint python -T api src/compact_storage.py --offline \
  --output /app/state/events/events.compact.sqlite3
```

This builds a new densely packed database, verifies integrity, foreign keys and
every table's row count, and prints progress plus a final size report. It leaves
the original in place. It requires free space for twice the logical database
size plus 8 GiB, conservatively allowing index construction. Interruptions leave
the original usable. After successful verification, with writers still stopped,
checkpoint the original and retain it under a rollback filename before installing
the compact copy. Preserve its ownership. Never discard an uncheckpointed WAL.
Do not start schema-6 containers against the compact database.

Compose runs maintenance with `--no-backups`. Capacity checks and WAL checkpoints
continue every 60 seconds, but automatic backups and their temporary database
copies are disabled. Backups are not required by the M2 rubric. The live database,
model artifacts and training/evaluation history remain in their existing volumes.
Previously created backups are not deleted automatically. Stop maintenance before
removing backup files from the separate `event_archives` volume. Do not remove
the live database or its WAL/SHM files in `event_logs`.

The optional backup implementation no longer runs
integrity scans against the live database or holds its source transaction while
validating/compressing the copy. Verification runs on the isolated copy; incremental
copying holds a fixed read snapshot so concurrent writes do not restart it, with
a ten-minute time budget. A failed backup preserves previous archives
and is retried later when backups are enabled. The configured rotation limits are
two verified backups within 24 GiB. These apply after rotation, not to the full-size
temporary database copy and new compressed file created during a backup. To opt
back into automatic backups, remove `--no-backups` from the maintenance command
and recreate that service.
Verification and compression of a large isolated copy can take much longer than
the ten-minute live-copy budget. Inspect `storage_backup` log entries for the
result; temporary `.observations-*` files belong to the active backup. Retain the
pre-conversion database until a fresh backup has succeeded, then remove that
redundant copy to restore headroom for future backups.

Our VM's private `.env` sets `STORAGE_BUSY_TIMEOUT=5` for Kafka ingestion and
request-log writes. The background request logger makes up to three attempts for
SQLite busy/locked errors; other errors and exhausted retries degrade storage
health. HTTP responses do not wait for these writes or retries. HTTP preparation
waiting uses the separate budgets above.

Before write transactions, persistent writers check an 8 GiB free-space reserve
and a 4 GiB WAL limit. A blocked reader can therefore pause ingestion/logging
before exhausting the disk; serving existing recommendations can continue.
Maintenance can checkpoint the WAL after the reader closes. `STORAGE_MAX_BYTES`
still limits main-database pages (96 GiB in Compose). These guards and compression
do not provide indefinite history storage: they make growth smaller and bounded
failures visible. No training or evaluation history is automatically expired.

The October 25 deployment checks captured 457/457 successful course responses
within 600 ms. A fresh schema-7 backup passed integrity and compression checks;
removing the redundant original database left 145 GiB free (38% disk usage).

## Retrain on recent production data

With the current source deployed in `/home/production`, run:

```bash
sudo env APP_REVISION=<deployed-source-commit> bash scripts/update_model.sh
```

The [script](scripts/update_model.sh) builds the update/API images while the API
continues serving, prepares data, runs `MovieDataset` validation, invokes the
existing [trainer](src/train.py), validates and installs the candidate, then
recreates only the API. Kafka and maintenance stay running. Allow up to ten
minutes for API startup, including the existing profile-cache checks. A short
serving interruption is accepted for M2. No credentials are needed by training.

[Preparation](src/prepare_recent_data.py) defaults to `[now - 24 hours, now)` in
UTC. It reads at most 200,000 retained events, split equally between the captured
`movielog2` partitions, using their indexed offset tails. It keeps parsed watch
and rating events in the window that were ingested by its end, drops movies
outside the candidate catalog and invalid IDs/ratings, and selects at most 5,000
users by usable-event count (ties: user ID). The movie pool is fixed before reading
recent outcomes: up to 2,000 catalog movies ranked by the previous model's
popularity, with movie-ID ties. These caps bound EASE's dense matrices; this is an
activity-biased sample, not the complete day's data. Watch retention stores the
latest position per user/movie, so watch counts are not exact views or minutes.

Movie features and licensing costs reuse the existing provisioned catalog;
movies absent from it are excluded. User descriptions use the latest cached API
snapshot available by the cutoff, or blank strings if none exists. There are no
live metadata/API/LLM calls during preparation or training. The SQLite snapshot
is closed before file export/training, and reads have a 90-second SQL budget to
avoid holding the live journal open indefinitely. The window and limits can be
changed with `--hours`, `--end` (offset-aware ISO timestamp), `--max-events`,
`--max-users`, and `--max-movies` after the script name.

Each run is retained in the model volume at `/app/models/updates/<UTC-time>-<pid>`:

| File under `data/` | Format and purpose |
| --- | --- |
| `events.csv.gz`, `users.csv.gz`, `movies.csv.gz` | Existing `MovieDataset` format, ready for the trainer and offline evaluation. |
| `catalog.csv.gz` | Full provisioned movie metadata, including `license_cost` and runtime. |
| `kafka_events.jsonl.gz` | Window-filtered source sample before training user/movie filtering; source/topic/partition/offset, timestamps, IDs, parse status and `parsed` fields. Includes recommendation records for online evaluation. |
| `llm_usage.jsonl.gz` | At most 5,000 most recently inserted attempts filtered by start time; attempt ID, start/finish, status, model, endpoint and usage. Failed calls with recorded usage are included. Full prompts are omitted. |
| `dataset-manifest.json` | Window, actual training dates, limits, counts, offset bounds, cap indicators, previous model hash and export checksums. |

Evaluation owners should use the manifest to report sample coverage, select a
time split before fitting an evaluation model, and avoid treating retained watch
rows as exact paid views. The usage export reflects attempts' current recorded
state, not a historical reconstruction; missing usage must not be counted as
zero cost. Exports are read-only snapshots; no consumer-group offsets are changed.
Copy only the needed run's `data/` directory for evaluation, keeping production
user descriptions out of Git.
The successful M2 run's exports are in
`/app/models/updates/20261028T051943Z-1887626/data` in the API container (the
`recommendationmodel_model` volume). Preserve this directory for the evaluation
owners and the report; its manifest identifies the exact snapshot and limits.

The candidate is saved as `candidate.npz` in its run directory. The
[installer](src/model_update.py) checks catalogs, array shapes, finite weights,
fallback recommendations, unchanged hyperparameters and export checksums before
replacing `/app/models/recommender.npz`. Failed preparation, training or validation
leaves that file untouched. An update lock prevents concurrent script runs, and
the previous artifact is retained as `/app/models/recommender.previous.npz`.
The existing manifest records training dates, export location and before/after
fingerprints. The final check requests a recommendation and matches its request
log's loaded model fingerprint to the candidate. Save that final JSON for the
report; a file replacement alone does not demonstrate a successful deployment.
Verification allows up to 30 seconds for the asynchronous request log to persist;
it still requires the exact request ID, status 200 and candidate fingerprint.
If startup fails after installation, restore `recommender.previous.npz` and
recreate the API; the candidate/export remain available for inspection. Run
directories are not automatically expired; retain the run used for the M2 results
and remove unneeded older run directories when they are no longer in use.

### Read-only online accuracy and cost evaluation (issue #32)

- **HitRate@20:** The fraction of successful recommendation responses with any
  strictly later watch of a top-20 movie by the same user, before one hour elapses.
  Responses with no observed watch count as misses.
- **Conditional HitRate@20:** The same hits divided by the responses with any
  observed watch during that hour. It is `null` if that denominator is zero.

The evaluator matches exact user/movie IDs. Duplicate source records and identical
user/time/ranked-list responses count once. Both partitions must span the requested
evaluation and follow-up periods. The saved watch table retains the latest record
per user/movie pair, so this is a metric on the retained observations.

**Reproduce the final results:** Use Python 3.12 with `requirements.txt` installed.
The VM archive `/home/wblackwo/m2-report-check.tar.gz` contains the unchanged
October 29 online export, the October 28 offline export, and the collected movie
fee CSV. Copy that archive from the VM first if running on another machine.
From the repository root on the VM:

```bash
mkdir -p data
tar -xzf /home/wblackwo/m2-report-check.tar.gz -C data

python3 src/evaluate_online.py \
  --data-dir data/m2-report-check/online \
  --licensing-fees data/m2-report-check/licensing-breakdown.csv \
  --start 2026-10-29T03:15:00Z --end 2026-10-29T05:00:00Z \
  --observation-end 2026-10-29T06:00:00Z --follow-up-seconds 3600 \
  --server cmu-online-mlip-vm02.andrew.cmu.edu:8082 \
  --output reports/online-evaluation.json
```

The output gives **21.98% overall** and **64.88% conditional** HitRate@20. Licensing
cost is **USD 14,335.2166534481**, rounded once to **USD 14,335.22**, with fees for
all **51,578** observed user/movie pairs. Each pair contributes one movie fee,
including watches without a recommendation match. Minute chunks do not add fees;
separate replays of the same pair are not separate units in this estimate.

**Movie fees:** The fee CSV combines saved catalog fees for 41,966 pairs
(USD 13,783.4263170865) with movie API fees for 9,612 pairs
(USD 551.7903363616). The existing [metadata API client](src/services/metadata_http.py)
collected fees for 6,453 distinct movies in 33 read-only requests, with up to 200
IDs per request and a one-second minimum interval. The API fees were collected
on November 8 and applied to the October 29 watch sample. This is an estimate
using the collected fees, not a historical billing total. The CSV retains
`fee_source` and `fee_observed_at` for each movie.

`--licensing-fees` reads `movie_id` and `license_cost_usd` from that CSV and
recomputes viewer counts and costs from the watch export. It does not trust the
CSV's stored counts or subtotals. The result records the fee file's SHA-256, and
the original snapshot files remain unchanged. Omitting this option reproduces
the original catalog-only subtotal and its 81.36% fee coverage. Preserve the
collected fee CSV to repeat the published estimate without new API requests.

**LLM pricing:** The evaluator leaves `cost.llm_usd` as `null`; the report prices
the provider export manually. In `decisions_usage_2026-10-29_2026-10-29.csv`, select
the 105 UTC minute buckets starting at or after 03:15 and before 05:00. They
contain 1,793 requests and 1,115,057 uncached input tokens, with zero output,
cache-read or cache-write tokens. All use `gpt-6-luna`, default tier, non-batch.
The operator confirms this is a Decisions export; `api_source` is unlabeled.
At [standard Decisions pricing](https://developers.openai.com/api/docs/guides/decisions#pricing-and-availability)
checked November 8, 2026, `1,115,057 / 1,000,000 * USD 0.10` gives **USD 0.1115057**.
Output tokens are not charged. Provider totals include reported retry usage;
do not add application attempt totals again.

Production exports, fee CSVs, usage exports and generated results stay outside Git.


### M2 report contribution

**Automated model updates:** A manually triggered [shell script](scripts/update_model.sh)
exports a bounded recent production sample with [preparation](src/prepare_recent_data.py),
validates it with `MovieDataset`, and runs the existing EASE [trainer](src/train.py)
with unchanged hyperparameters. It saves and [validates a candidate](src/model_update.py)
before replacing the model in the persistent volume and restarting the API through
Compose. Preparation/training/validation failures preserve the current artifact;
one previous artifact is retained. The deployment check verifies a successful
response was served with the candidate's fingerprint.

The VM run of source `fe91403` on October 28, 2026 completed the full command.
Its requested window was the previous 24 hours, bounded to 200,000 retained
events. The selected training events spanned **02:32:40–05:09:30 UTC on October 28**:
13,619 events, 8,253 user/movie pairs, 5,000 users and 2,000 movies. EASE training
took 1.63 seconds with regularization 100 and minimum positive rating 6.
API startup took about six minutes, including the existing profile-cache checks.

| Deployment evidence | Result |
| --- | --- |
| Previous model SHA-256 | `6036093ce0cd94cb5aa6848696cdb3bcf1fc8eee617725cebc0488874231f9a7` |
| Updated model SHA-256 | `47a2b22f7589bcf0b4753663917bbfcfc031442efa3ddb3697fd401c4acfaaa6` |
| Verified request | `047b792476f24a76ba8cd4b76d54f032`: HTTP 200, 20 recommendations, 28.052 ms over localhost; saved request version matched the updated fingerprint. |

The script finished with `status: deployed`. API and storage health checks passed;
all 190 accepted request logs had been written, with zero failed or rejected writes
at that check. The snapshot manifest and raw run log remain on the VM, outside Git.

**Pipeline structure:** [Kafka ingestion](src/consume_events.py) and the
[metadata client](src/services/metadata.py) persist observations in SQLite. Recent
data preparation exports the existing three-table dataset format; the
[dataset module](src/dataset.py) validates it and combines watches/ratings into
user/movie interactions. [EASE](src/recommender.py) fits and serializes weights,
and the update installer promotes the candidate. The
[recommendation service](src/services/recommendation.py) loads the model and uses
live history or the LLM cold-start path; [request logging](src/api/request_logging.py)
records outputs and model versions for evaluation. Evaluation is separate from
production fitting. The [update tests](tests/test_model_update.py) exercise sample
boundaries, metadata cutoffs, training compatibility, failed promotion, loaded
version verification and the shell script's failure behavior without production
connections.

## Schema and drift checks

Existing Kafka parsing validates timestamps, user IDs, rating bounds and event
grammar. Parser version 2 also rejects movie IDs containing the delimiters or
whitespace that cannot appear in our recommendation output. Invalid events stay
in the audit log as parse failures and are excluded from live history/training.
The recommendation route normalizes positive 64-bit integer user IDs and returns
422 for invalid IDs. Its existing response model enforces finite scores and
1–20 unique movie IDs.

[Shared metadata validation](src/data_quality.py) is called by the
[collector](src/services/metadata.py) and production sampler, after the existing
[HTTP decoder](src/services/metadata_http.py) checks identities and response shape.
It checks nullable text fields, whole ages
from 0 to 120, finite nonnegative runtime/cost, and supported genre shapes.
Numeric strings, missing/null optional fields, zero/unknown runtime, empty
descriptions and extra fields are supported. Identity matching, JSON shape,
nonfinite JSON, duplicate keys, size limits and timeouts reuse existing checks.
Invalid record fields are retained in the fetch audit but excluded from usable
metadata snapshots; valid records from the same batch remain usable. Invalid
batch identities/JSON reject the entire batch. Unresolved users follow the
existing cold-start fallback/retry path.

[Production checks](src/check_data_quality.py) read at most 5,000 retained Kafka
rows across partitions and 5,000 request logs, filtered to the requested 24-hour
window. Kafka selection uses ingestion time, including malformed events;
requests use start time. Offset/row-ID tail reads avoid full-database scans. The
live read transaction closes before decoding or making API calls. Each check
also reads the user/movie APIs for fixed cohorts of up to 100 IDs each, with a
one-second minimum call interval. The initial user cohort comes from sampled
Kafka users; movies come from the provisioned catalog. Metadata reflects API
state at check time, not a reconstruction of past metadata.

| Source | Compared categorical distributions |
| --- | --- |
| Kafka | Schema validity, event-type proportions among non-watch records, and rating value. |
| User API | Schema validity, age bands and description presence. Age cutoffs are 18, 30, 45 and 60. |
| Movie API | Schema validity, genre combinations, runtime bands at 1/60/120/180 minutes and cost bands at USD 0.01/0.1/1/10. Missing values form a separate category. |
| Recommendation API | Schema validity, HTTP status, serving method and latency bands at 100/400/600 ms. |


Kafka profiles retain counts for all event types, but event-type drift compares
only ratings, recommendations and account registrations. Watch records are
buffered and replaced by the latest record per user/movie, so their retained
share changes with replay and retention and cannot estimate their stream
frequency. Watch rows still contribute to schema checks. We do not claim to
measure drift in watch frequency from this compacted sample. Comparison filters
watch counts from both histograms without changing the saved reference.

Each distribution uses total variation distance, half the sum of absolute
differences between reference/current category fractions. Distance greater than
0.30 flags strong drift. A source needs at least 50 observations in both samples;
otherwise the run reports insufficient data and fails. Features with fewer than
50 values in either sample are explicitly unassessed, including rare ratings.
More than 10% invalid records in a source also fails the check. Smaller counts of
schema failures remain visible and those individual records are skipped/rejected.
Results name the affected source, feature/reason and threshold. These coarse
checks detect large changes in the sampled data, not every kind of drift.

Establish a production reference once, after deploying the source and building
the `model-update` image. This reads the course APIs and stores aggregates and
cohort IDs in the model volume, with no LLM calls:

```bash
sudo docker compose --project-name recommendationmodel run --rm --no-deps -T \
  model-update src/check_data_quality.py \
  --save-reference /app/models/data-quality-reference.json
```

This refuses to overwrite an existing reference or save one with insufficient
coverage or excessive schema failures. Keep the reference fixed. Replace it
only after reviewing a legitimate source change and preserving the old file.
Run a current comparison with:

```bash
sudo docker compose --project-name recommendationmodel run --rm --no-deps -T \
  model-update src/check_data_quality.py \
  --reference /app/models/data-quality-reference.json
```

The CLI exits 0 for a passed comparison, 2 for findings and 1 for execution errors.
`--output` saves the report outside Git. In Compose, `DATA_QUALITY_REFERENCE`
points [recent-data preparation](src/prepare_recent_data.py) at this reference.
Preparation runs the same checks before creating a candidate dataset and
rejects model updates when checks fail. Passing reports are retained as
`data-quality.json` with the dataset, including the reference fingerprint.
Standalone fixture/M0 callers can omit `--quality-reference`; the production
update service supplies it. No drift scan or network call is added to the HTTP
request path, and serving continues when an update is rejected.

**M2 data-quality report contribution:** We reuse Kafka and recommendation API
schemas and add shared user/movie metadata field validation, preserving supported
missing values and cold-start fallback. [Production checks](src/check_data_quality.py)
compare bounded retained Kafka/request samples and fixed cohorts of 100 live
user/movie API records against an explicit production reference. Histograms cover
schema validity, non-watch event mix and ratings, user age/descriptions, movie runtime/cost/genres,
and API status/method/latency. Total variation distance greater than 0.30 flags
strong drift; fewer than 50 source observations is inconclusive and blocks updates,
as does a schema failure rate above 10%. Data preparation runs these checks before
training, retaining a report on success and preserving the deployed model on
failure. [Tests](tests/test_data_quality.py) cover malformed and supported inputs,
normal variation, deliberate large shifts in every source, insufficient coverage,
bounded reads and released SQLite snapshots. Production samples and references
stay outside Git. On 2026-10-29 at 06:14–06:21 UTC, checks before and after a
production model update passed for 5,000 Kafka records, 5,000 request logs and
100 records from each metadata API, with no observed schema failures. The
largest drift distance was 0.10787, below 0.30, against the unchanged reference.
The training export retained its passing report at
`/app/models/updates/20261029T061410Z-1965682/data/data-quality.json`.
The verified new model (`673e4103…`) returned 20 recommendations in 24.387 ms.
Three additional localhost requests completed in 2.731–23.331 ms; zero,
nonnumeric and out-of-range user IDs returned 422. These timings exclude
course-to-VM network latency. The offline suite passed 380 tests and 320 subtests
with 89% overall coverage, including deliberate drift and malformed-data cases.
