# Milestone 4: Fairness, security, and feedback loops

## Anticipating risks

### Fairness risks

We traced how user data, watch history, and profile preparation affect access to
personalized lists. Users with sparse histories or profiles that take longer to
load may get generic lists. Existing exposure shapes the watches and ratings we
see, and course age records cover some users more consistently than others.
Viewers can lose useful recommendations, while less-exposed titles have fewer
opportunities to collect feedback.

Age is the attribute we audit because it also affects safety restrictions. We
want comparable access to personalization without relaxing those restrictions
or increasing latency and LLM cost while waiting for a profile. Our requirement
is a gap of at most five percentage points in full personalized top-20 delivery
between eligible adults ages 18-39 and 40+. Logging eligibility separately from
the result improves measurement without collecting another demographic field.
We use course age records, not demographic guesses from names or behavior.
[Fairness method](M4_FAIRNESS.md)

### Feedback loop risks

We used the world-machine boundary to trace how a ranked list can change later
inputs. Recommendations influence what viewers notice. Watches and ratings then
feed the next model, whose previous popularity also helps select the next
training movie pool. Early exposure can therefore reinforce itself. Users with
less common tastes and less-exposed titles can lose discovery opportunities.
Existing demand and discovery outside our service also affect viewing.

We mitigate concentration by promoting one less-popular title into the top ten
when its EASE score is close to the title it replaces. The swap keeps the same
twenty titles and preserves the age filter. It changes possible exposure without
claiming that every later watch was caused by our recommendations.
[World-machine diagram and analysis](M4_FEEDBACK_LOOP.md)

### Security risks

We used STRIDE to trace public requests through both serving slots, preparation
queues, course metadata, and the paid LLM. A user ID is not proof of account
ownership or existence. Requests for distinct IDs can create work that continues
after the HTTP response falls back, competing with legitimate signups for worker
time and external services. Per-user caching and per-process queue limits do not
bound durable work across both slots.

Our control is one shared admission budget for public-triggered preparation,
with the existing age-filtered fallback when it is exhausted. Request logging
and recommendation-result events cannot bypass it. Signup, watch, and rating
preparation retain an independent background path.
[Data flow and STRIDE findings](M4_SECURITY.md#anticipated-risk)

### Safety risks

We traced recorded age through the age band, content filter, and returned slate.
The safety analysis uses FMEA to compare failure modes. A wrong adult age can
put a minor in the unrestricted band and expose them to explicit content.
Missing ages already take the restrictive path; incorrect known ages need a
different control.

The safety change withholds nine catalog titles classified NC-17 from every age
band. This does not depend on the user's recorded age. It reduces adult catalog
choice and does not cover every unsuitable title, including R-rated movies.
[Hazard analysis and scores](M4_SAFETY.md#hazard-analysis)

## Risk analyses and mitigations

### Fairness

**Owner:** Muhammad Fouly

**Reviewer:** William Blackwood
([review on PR 73](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/73#pullrequestreview-6270517633))

Our unit is each user's first retained request in a ten-minute window. A full
personalized result has twenty distinct ranked movies from EASE or a preference
profile, with no popularity backfills. Usable positive history or a ready
profile makes a user eligible. We join only course ages available at request
time and no more than 24 hours old. We do not use post-exposure engagement as
ground truth for candidates the user never saw.

The baseline had usable ages for 4,496 of 5,663 users, but no eligibility field.
We deployed [eligibility logging](src/services/recommendation.py) on December 8
using inputs already available to the service.
[Rollout evidence](verification/m4-fairness-rollout.json)

Known eligibility rose from **0 of 5,663 to 6,086 of 6,086**. All 6,083 eligible
users had an age on file, but 1,171 records were older than 24 hours. That left
4,912 usable ages, or 80.7%, below our 90% coverage threshold. All 4,591 eligible
adults ages 18-39 and 262 ages 40+ with usable ages received a full personalized
list. That observed subset does not establish the population gap. Fresh ages
were less common for cold-start users than EASE users.

The mitigation improved eligibility coverage, not age coverage. Blue recorded
7,181 accepted requests with no failed or rejected writes. p95 latency changed
from 45.0 to 57.1 ms across different live-traffic windows, so the difference
cannot be attributed to logging alone. The fairness gap remains undetermined.
[Method and before/after results](M4_FAIRNESS.md)

### Feedback loops

**Owner:** William Blackwood

**Reviewer:** Sara Santini
([PR 72](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/72))

We froze the 53 most popular titles, the top 10% of positive-popularity titles
in the model, and measured their share of top-ten positions. The baseline used
3,166 EASE responses from December 5, 07:54-08:04 UTC. We also measured subsequent
watch-pair concentration and one-hour HitRate@20, keeping their selective
observation and retention limits separate from exposure.

We deployed the [rerank](src/feedback_rerank.py) at 21:48 UTC with the same model
weights and cohort. It can swap a title from ranks 11-20 into rank ten when its
score is within the preset 10% relative margin. The after window,
21:49-21:59 UTC, contained 7,273 eligible EASE responses.

| Measure | Before | After |
| --- | ---: | ---: |
| Popular-cohort share of top-ten positions | 83.94% | 82.66% |
| Popular-cohort share of later observed watch pairs | 55.08% | 39.94% |
| One-hour HitRate@20 | 56.35% | 2.28% |

The rule activated on 1,193 responses. Undoing those swaps on the same after
slates shows a 1.64-percentage-point reduction in top-ten concentration. The
HitRate drop is unresolved. The windows were nearly fourteen hours apart, and
the later window had far fewer retained watch pairs per user. The evidence
supports reduced concentration in served ranks, not improved viewing quality
or a long-term change in the training loop.
[Analysis and aggregate evidence](M4_FEEDBACK_LOOP.md) ·
[PR 72](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/72)

### Security

**Owner:** Daniel Urbonas

**Reviewer:** William Blackwood
([review on PR 78](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/78#pullrequestreview-6309239943))

We used STRIDE to trace requests through both serving slots, metadata, and the
LLM. Per-user deduplication and the worker lock did not bound durable work across
distinct IDs. The [audit](src/audit_cold_start.py) measures missing-user lookups,
cold-start fallbacks, and latency in fixed ten-minute production windows.

We deployed the [shared budget](src/storage/live.py) to both APIs and the Kafka
consumer on December 11. It admits four new public preparations per 60 seconds
in total and uses the existing safe fallback when exhausted. Request logging
and recommendation-result events cannot bypass it; signup, watch, and rating
preparation keeps its own path. Each slot retained its own weights, catalog,
and unrelated ranking policies.
[Rollout and live verification](verification/m4-security-rollout.json)

| Measure | Before, 07:28:58-07:38:58 UTC | After, 08:59-09:09 UTC |
| --- | ---: | ---: |
| Retained successful requests | 3,284 / 3,284 | 2,987 / 2,987 |
| Missing-ID lookups / requested lookups | 170 / 2,173 | 43 / 338 |
| Missing-user lookups per 1,000 requests | 51.77 | 14.40 |
| Cold-start fallbacks | 0 | 2 (0.067%) |
| Ordinary budget deferrals | Not recorded | 0 |
| API p50 / p95 / p99 | 19.63 / 41.91 / 52.92 ms | 17.73 / 36.57 / 45.31 ms |

Both table tails bracketed their windows. The baseline had cumulative logging
failures, so it may omit requests. In the after window, all 2,987 accepted writes
were saved with no failures or rejections; forty readiness checks passed and
Kafka cursors advanced without a consumer restart.
[Before](verification/m4-security-before.json) ·
[After](verification/m4-security-after.json)

Neither window contained a public preparation attempt. The two after fallbacks
had no descriptions or positive history, not budget exhaustion. Separately, six
synthetic requests across both live slots produced four admissions and two
deferrals, all with twenty recommendations. The deferred responses took
38.02 and 3.77 ms.

The first [after capture](verification/m4-security-transition.json) ran during
Kafka restart replay. We kept it separately and chose the final window only
after ingestion caught up and the temporary catch-up consumer drained. We also
increased the background SQLite wait from one to ten seconds during rollout.

The lower lookup rate does not establish less abuse or better metadata
availability: the missing share of requested lookups rose from 7.82% to 12.72%.
New accounts and upstream metadata delays are ordinary explanations, and proxy
records do not reliably identify the original caller.
Job selection, delayed legacy refreshes, traffic mix, and the database setting
also changed. The evidence verifies the live admission bound and continued
normal serving, not a causal latency gain. A burst can still delay legitimate
personalization. This sample did not measure that cost because no ordinary
request attempted preparation.
[Threat model, methods, results, and limits](M4_SECURITY.md)

### Safety

**Owner:** Sara Santini

**Reviewer:** William Blackwood
([review on PR 75](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/75#pullrequestreview-6300437895))

The baseline audit found zero slates containing a listed title in 20,000
successful requests from 01:06-01:37 UTC on December 11, including zero in
19,782 adult-band slates. The adult band is a proxy for where mis-aged minors
would be served. The logs establish recommended titles and assigned bands,
not true age or actual viewing.
[Auditor](src/audit_content_safety.py) ·
[Baseline](verification/m4-safety-before.json)

We deployed the nine-title blocklist across ranked and backfill candidates in
every age band. Both slots reported the same blocklist version and passed
probes covering all nine titles.
[Content policy](src/content_ratings.py) ·
[Rollout](verification/m4-safety-pr75-rollout.json)

The repeat audit from 13:38-14:25 UTC found zero listed titles in 20,000 slates,
including 19,762 adult-band slates. Every slate had twenty recommendations,
and adults recorded zero removals. p95 was 48.0 ms before and 47.6 ms after.
Different traffic windows limit attribution; zero hits in both samples leave
the exposure reduction unmeasured. The policy also excludes nine titles for
adults, while R-rated titles remain outside its scope.
[After audit](verification/m4-safety-pr75-after.json) ·
[Hazard analysis](M4_SAFETY.md)

## Incident postmortem

Course staff reported explicit recommendations to children on December 1 at
20:30 ET. Sara led the response and William handled the engineering work. The
team moved the response into one incident channel at 20:47. The investigation
found that the model used neither movie content ratings nor an age-based output
filter. Before containment, 258 of 500 sampled movie recommendations to known
minors exceeded the user's age limit.

We chose a curated PG fallback rather than stop serving minors. It went live at
22:28 ET, 1 hour 58 minutes after the report. The permanent age filter was
verified and reported on December 2 at 23:05 ET. It checks normal and fallback
responses, treats unknown ages conservatively, and fills gaps with eligible
movies. In the permanent sample, all 440 movies returned to known minors had
eligible certifications and every sampled list still contained twenty movies.
[Policy and production measurements](M4_CONTENT_SAFETY.md)

The team held a blameless postmortem on December 3. Named response roles and one
communication channel helped coordination. Detection was the larger weakness:
the readiness alert could remain healthy while the service returned unsuitable
movies. A storage problem also complicated the response. The failure was in our
data and serving controls, not an individual decision.

The [response plan](INCIDENT_RESPONSE.md#after-the-incident) now requires
age-suitability checks for a child, teenager, and unknown-age account, including
deadline fallback. It also calls for before/after samples and retaining a
verified protected slot when a check fails. The lessons are to review available
user attributes and missing catalog fields before release, monitor suitability
as well as availability, and preserve evidence before changing the service.
[Timeline and full postmortem](postmortem-incident-2026-12-01.md)

## Reflection

The service has several serving paths, and an output rule is useful only if it
also covers cold start, timeouts, and both slots. The cold-start rollout also
showed that startup reconciliation of more than half a million cached profiles
makes releases and rollback slow. We would separate that backfill from API
readiness while retaining provenance checks before a profile is served.
We would invest further in
testing those paths together, preserving comparable telemetry, and separating
background preparation from request traffic. The feedback-loop results also
show why an exposure improvement should not be reported as a quality improvement
without looking at what happened to the watch data.

The incident gave the team clear response roles and one place to coordinate.
For planned work, we would agree on release windows, evidence definitions, and
review handoffs earlier. That would make it easier to combine each owner's
analysis without changing another person's running policy or losing the
observation window needed to evaluate a mitigation.
