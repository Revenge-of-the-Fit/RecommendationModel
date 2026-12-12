# Milestone 4

## Fairness risks

We traced how user data, watch history, and profile preparation affect access to personalized lists. Users with sparse histories or profiles that take longer to load may get generic lists. Existing exposure shapes the watches and ratings we see, and course age records cover some users more consistently than others. Age is relevant to users and to the team enforcing age safety. We want comparable access to personalization without relaxing age restrictions or increasing latency and LLM cost while waiting for a profile. Our requirement is a gap of at most five percentage points in personalized top-20 delivery between eligible adults ages 18–39 and 40+. Logging eligibility improves how we measure it.

## Fairness analysis and mitigation

**Owner** Muhammad Fouly

**Reviewer** William Blackwood ([review on PR #73](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/73#pullrequestreview-6270517633))

We audited each user's first retained recommendation request in comparable ten-minute windows. Usable positive history or a ready profile makes a user eligible. We measured whether the response delivered 20 personalized results and matched age from course records available at request time. The baseline had usable ages for 4,496 of 5,663 users, but eligibility was absent. We deployed [eligibility logging](src/services/recommendation.py) on December 8 using inputs already available to the service. [Rollout evidence](verification/m4-fairness-rollout.json)

Known eligibility rose from **0 of 5,663** to **6,086 of 6,086**. All 6,083 eligible users had an age on file (100%). For 1,171 users, the record was older than 24 hours, leaving 4,912 usable ages (80.7%). Usable ages included 4,591 eligible adults ages 18–39 and 262 ages 40+. Fresh ages were less common for cold-start users than EASE users. The audit's 90% threshold was unmet, so the age-group gap remains unknown. Blue logged 7,181 accepted requests with zero failed or rejected writes. p95 latency rose from 45.0 to 57.1 ms across the two windows, which used different live traffic. [Method, cohort counts, and reproduction steps](M4_FAIRNESS.md)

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

We propose one shared admission budget for public-triggered preparation, with
the existing age-filtered fallback when it is exhausted. Request logging and
recommendation-result events must not bypass it. Signup, watch, and rating
preparation would retain an independent background path.
[Data flow and STRIDE findings](M4_SECURITY.md#anticipated-risk)

## Security analysis and mitigation

**Owner:** Daniel Urbonas

We audited the path from an unprepared public request to durable preparation.
The worker lock prevents concurrent paid cache misses, but request persistence
and Kafka recommendation results can still enqueue distinct users. Retry
backoff limits how soon one job repeats, not how many jobs public traffic can
create.

The [telemetry audit](src/audit_cold_start.py) measures missing-user metadata
lookups per 1,000 retained backend requests, cold-start fallback frequency, and
p50/p95/p99 API latency in the same fixed window. It records coverage and both
serving identities. Missing metadata can reflect real new users or upstream
delays, and proxy/backend records cannot reliably identify the original caller.

The [production baseline](verification/m4-security-before.json) covers December 11,
07:28:58-07:38:58 UTC. Among 3,284 retained successful requests, there were no
cold-start fallbacks or preparation attempts. User-metadata fetches had 170
missing-ID lookups, or **51.77 per 1,000 requests**. API p50/p95/p99 latency was
19.63/41.91/52.92 ms. Both table tails bracketed the window.

The sample shows missing metadata, but not the anticipated serving degradation.
Background preparation and retries are ordinary explanations, and metadata
records cannot identify which public request created a job. Cumulative logging
failures also mean the retained sample is not guaranteed complete. We propose a
shared public-work budget and compare its capacity benefit with deferrals,
fallback frequency, and latency for legitimate cold users.
[Threat model, audit method, and proposed control](M4_SECURITY.md)
