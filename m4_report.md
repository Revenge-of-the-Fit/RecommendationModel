# Milestone 4

## Fairness risks

We traced how user data, watch history, and profile preparation affect access to personalized lists. Users with sparse histories or profiles that take longer to load may get generic lists. Existing exposure shapes the watches and ratings we see, and course age records cover some users more consistently than others. Age is relevant to users and to the team enforcing age safety. We want comparable access to personalization without relaxing age restrictions or increasing latency and LLM cost while waiting for a profile. Our requirement is a gap of at most five percentage points in personalized top-20 delivery between eligible adults ages 18–39 and 40+. Logging eligibility improves how we measure it.

## Fairness analysis and mitigation

**Owner** Muhammad Fouly

**Reviewer** William Blackwood ([review on PR #73](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/73#pullrequestreview-6270517633))

We audited each user's first retained recommendation request in comparable ten-minute windows. Usable positive history or a ready profile makes a user eligible. We measured whether the response delivered 20 personalized results and matched age from course records available at request time. The baseline had usable ages for 4,496 of 5,663 users, but eligibility was absent. We deployed [eligibility logging](src/services/recommendation.py) on December 8 using inputs already available to the service. [Rollout evidence](verification/m4-fairness-rollout.json)

Known eligibility rose from **0 of 5,663** to **6,086 of 6,086**. All 6,083 eligible users had an age on file (100%). For 1,171 users, the record was older than 24 hours, leaving 4,912 usable ages (80.7%). Usable ages included 4,591 eligible adults ages 18–39 and 262 ages 40+. Fresh ages were less common for cold-start users than EASE users. The audit's 90% threshold was unmet, so the age-group gap remains unknown. Blue logged 7,181 accepted requests with zero failed or rejected writes. p95 latency rose from 45.0 to 57.1 ms across the two windows, which used different live traffic. [Method, cohort counts, and reproduction steps](M4_FAIRNESS.md)

In a follow-up using all ages on file at request time, both adult groups had 100% fully personalized delivery, a gap of zero percentage points. The 13 misses among users with older age records were minors whose lists included age-appropriate popular replacements. [Follow-up method and counts](M4_FAIRNESS.md#what-changes-when-we-include-older-age-records)

## Safety risks

We used a failure modes and effects analysis to trace how the recorded age determines which titles a user receives. An age recorded incorrectly as 18 or older can put a minor in the adult band and expose them to NC-17 titles. We prioritized this failure by scoring severity, occurrence, and detectability. Blocking the nine known NC-17 titles across all age bands reduces reliance on the age record. [Hazard analysis and scores](M4_SAFETY.md#hazard-analysis)

## Safety analysis and mitigation

**Owner** Sara Santini

**Reviewer** William Blackwood ([review on PR #75](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/75#pullrequestreview-6300437895))

The baseline audit found zero slates containing a listed title in 20,000 successful requests from 01:06–01:37 UTC on December 11, including zero in 19,782 adult-band slates. The adult band is a proxy for where mis-aged minors would be served. The logs establish which titles were recommended and the assigned band. True age and actual viewing are outside this measure. [Auditor](src/audit_content_safety.py) · [Baseline data](verification/m4-safety-before.json)

We deployed a nine-title blocklist that filters ranked and backfill candidates in every age band. Both API slots reported the same blocklist version and passed probes covering all nine titles. [Content policy](src/content_ratings.py) · [Rollout receipt](verification/m4-safety-pr75-rollout.json)

The repeat audit from 13:38–14:25 UTC found zero listed titles across 20,000 slates, including 19,762 adult-band slates. Every slate had 20 recommendations, and the adult band recorded zero removals. API p95 latency was 48.0 ms before and 47.6 ms after. The different traffic windows limit latency attribution, and zero hits in both samples leave any reduction in exposure unmeasured. The policy excludes nine titles for adults as well, and R-rated titles are outside its scope. [Post-deployment audit](verification/m4-safety-pr75-after.json)

## Feedback loop risks

We traced how EASE rankings can influence viewing and how those views return through Kafka to a training pipeline that selects movies using prior model popularity. Early visibility can give popular titles more training data and reduce discovery for viewers who prefer less common titles. External discovery and existing demand can also drive watches. A bounded promotion of a similarly scored, less popular title can reduce concentration in the most visible ranks. [World–machine diagram and analysis](M4_FEEDBACK_LOOP.md#anticipated-risk)

## Feedback loop analysis and mitigation

**Owner** William Blackwood

**Reviewer** Sara Santini ([PR #72](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/72))

We froze a cohort of 53 popular titles and audited 3,166 baseline and 7,273 post-deployment EASE responses using the same model weights. At baseline the cohort occupied 83.94% of top-10 positions and accounted for 55.08% of later retained watch pairs, a pattern consistent with popularity reinforcement. After age filtering, the deployed rerank can move one scored title outside the cohort from ranks 11–20 to rank 10 within a 10% relative score margin. The swap preserves top-20 membership and can give the promoted title more visibility at the cost of a lower model score at rank 10. [Audit method](src/audit_feedback_loop.py) · [Baseline](verification/m4-feedback-baseline-2026-12-05.json) · [Rerank](src/feedback_rerank.py) · [Rollout](verification/m4-feedback-rollout-2026-12-05.json)

Top-10 concentration fell to 82.66%. Reversing the 1,193 logged swaps on the same post-deployment slates showed a 1.64 percentage-point reduction due to the rerank. One-hour HitRate@20 fell from 56.35% to 2.28%. The windows were nearly 14 hours apart, and the later window had substantially fewer retained watch pairs per user. The comparison leaves the effect on viewing quality and future training unresolved. [Post-deployment evidence](verification/m4-feedback-post-2026-12-05.json)

## Security risks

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

## Security analysis and mitigation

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

## Incident postmortem

Course staff reported explicit movie recommendations to children on December 1 at 20:30 ET. Sara Santini led the response, William Blackwood handled engineering, and the team moved coordination into a dedicated Slack channel at 20:47 ET. User age was available, but the recommender used neither age nor movie certifications to decide what to serve. The team chose to keep serving minors and users of unknown age from a 50-title, studio-sourced PG allowlist while building a permanent filter. Containment went live at 22:28 ET, 1 hour 58 minutes after the report. [Incident timeline](postmortem-incident-2026-12-01.md) · [Containment issue](https://github.com/Revenge-of-the-Fit/RecommendationModel/issues/67)

The permanent filter uses US film certifications to retain age-eligible ranked picks and replace ineligible ones, including on the deadline fallback. Deployment checks verified it at 00:56:37 UTC on December 3. Both API slots passed regular and fast-fallback probes for children, teenagers, and users of unknown age. The public gateway passed regular probes for all three groups, and every probe returned 20 distinct eligible movies. The team reported resolution at 23:05 ET on December 2. [Permanent implementation](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/69) · [Rollout and audit evidence](M4_CONTENT_SAFETY.md#production-results)

Each audit window contained 2,000 retained HTTP 200 responses. The table counts individual movie appearances in served slates for known minors.

| Production sample (UTC) | Known over age limit | Unknown certification | Slates shorter than 20 |
| --- | ---: | ---: | ---: |
| Dec 1, 04:38–05:42, before containment | 258 / 500 | 64 | 0 / 25 |
| Dec 2, 17:55–17:59, temporary PG list | 0 / 680 | 274 | 0 / 34 |
| Dec 3, 00:57–01:00, permanent filter | 0 / 440 | 0 | 0 / 22 |

During containment, all 54 sampled requests for minors or users of unknown age received full slates from the allowlist. Direct probes against both slots and the gateway confirmed 20 distinct PG titles for each of those groups. The audit catalog independently matched 406 of 680 movie appearances for known minors to PG. The remaining 274 had studio-sourced PG entries on the allowlist. After permanent rollout, the two unknown-age requests each received 20 G or PG movies. The filter replaced 327 titles across 24 minor or unknown-age requests and kept every sampled slate at 20. The audits measure titles served. Actual viewing was outside their scope. [Per-group counts and probe details](M4_CONTENT_SAFETY.md#production-results)

At the December 3 blameless postmortem, the team identified clear response roles and a single channel as strengths. Readiness monitoring had missed unsafe output, and a concurrent storage problem complicated diagnosis. The updated plan requires age-suitability probes on both slots, including the deadline fallback, and before-and-after samples. It also requires recording the response timeline and retaining traffic on a verified protected slot if a check fails. [Full postmortem](postmortem-incident-2026-12-01.md) · [Updated response plan](INCIDENT_RESPONSE.md#after-the-incident)
