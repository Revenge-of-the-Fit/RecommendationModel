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
