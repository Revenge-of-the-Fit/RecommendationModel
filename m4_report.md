# Milestone 4

## Fairness risks

We traced how user data, watch history, and profile preparation affect access to personalized lists. Users with sparse histories or profiles that take longer to load may get generic lists. Existing exposure shapes the watches and ratings we see, and course age records cover some users more consistently than others. Age is relevant to users and to the team enforcing age safety. We want comparable access to personalization without relaxing age restrictions or increasing latency and LLM cost while waiting for a profile. Our requirement is a gap of at most five percentage points in personalized top-20 delivery between eligible adults ages 18–39 and 40+. Logging eligibility improves how we measure it.

## Fairness analysis and mitigation

**Owner** Muhammad Fouly

**Reviewer** William Blackwood ([review on PR #73](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/73#pullrequestreview-6270517633))

We audited each user's first retained recommendation request in comparable ten-minute windows. Usable positive history or a ready profile makes a user eligible. We measured whether the response delivered 20 personalized results and matched age from course records available at request time. The baseline had usable ages for 4,496 of 5,663 users, but eligibility was absent. We deployed [eligibility logging](src/services/recommendation.py) on December 8 using inputs already available to the service. [Rollout evidence](verification/m4-fairness-rollout.json)

Known eligibility rose from **0 of 5,663** to **6,086 of 6,086**. All 6,083 eligible users had an age on file (100%). For 1,171 users, the record was older than 24 hours, leaving 4,912 usable ages (80.7%). Usable ages included 4,591 eligible adults ages 18–39 and 262 ages 40+. Fresh ages were less common for cold-start users than EASE users. The audit's 90% threshold was unmet, so the age-group gap remains unknown. Blue logged 7,181 accepted requests with zero failed or rejected writes. p95 latency rose from 45.0 to 57.1 ms across the two windows, which used different live traffic. [Method, cohort counts, and reproduction steps](M4_FAIRNESS.md)

In a follow-up using all ages on file at request time, both adult groups had 100% fully personalized delivery, a gap of zero percentage points. The 13 misses among users with older age records were minors whose lists included age-appropriate popular replacements. [Follow-up method and counts](M4_FAIRNESS.md#what-changes-when-we-include-older-age-records)
