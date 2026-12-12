# Fairness audit details

We compare how often eligible adults ages 18–39 and 40+ get a full personalized top-20 list. We set a tolerance of five percentage points. The audit uses the first retained request per user in each ten-minute window. A full personalized list is an HTTP 200 response with 20 distinct ranked movies from EASE or a preference profile, with zero popularity backfills. The audit covers retained API requests. A failure at the gateway or a failed log write can leave a request out of the sample.

## How the audit works

The [recommendation service](src/services/recommendation.py) records whether it had usable positive history or a usable preference profile. The [request log](src/api/request_logging.py) keeps this eligibility status alongside the actual outcome. A user with usable history can still get a popularity fallback if ranking takes too long. That request counts as eligible and the outcome is no personalized list. If the API skipped ranking or could not determine eligibility, the log records it as unknown.

The [audit script](src/audit_fairness.py) looks up each sampled user's existing course age snapshot in SQLite. It uses the most recent snapshot fetched by the start of the request, within the prior 24 hours. Missing, stale, or invalid ages count against coverage. The script publishes aggregate counts. The logging change adds no demographic field.

We chose two 90% coverage checks for this audit. One checks that at least 90% of sampled users have a known eligibility status. The other checks that at least 90% of users recorded as eligible have a usable age, before dividing them into adult age groups. The audit also checks for at least 100 eligible adults with known outcomes in each group. Canvas asks us to account for missingness and explain what the evidence supports. The percentage thresholds and minimum group size are our choices.

## Production results

| Measure | Before | After |
| --- | ---: | ---: |
| First retained requests | 5,663 | 6,086 |
| Known eligibility | 0 (0%) | 6,086 (100%) |
| Usable age for all sampled users | 4,496 (79.4%) | 4,913 (80.7%) |
| p95 API latency | 45.0 ms | 57.1 ms |

In the [baseline](verification/m4-fairness-before.json), the age join identified 4,180 adults ages 18–39 and 259 ages 40+. The eligibility field was absent. In the [after sample](verification/m4-fairness-after.json), 6,083 users were eligible and three were ineligible. A read-only recheck of the same window found an age on file before the request for all 6,083 eligible users (100%). The audit counted 4,912 of those records (80.7%) because they were fetched in the previous 24 hours. The other 1,171 stored ages passed format checks. Of those records, 41 were 24–25 hours old, 502 were 25–48 hours old, and 628 were over 48 hours old.

Among eligible users with a usable adult age, all 4,591 ages 18–39 and all 262 ages 40+ received a full personalized list. Age coverage differed by serving method. It was 80.8% for EASE and 69.7% for cold start after rollout. The sample fell short of the age coverage requirement, so the fairness gap remains undetermined.

Green served traffic while blue restarted. Blue passed the age safety checks with the same model, training snapshot, and ranking policy. A [verified public request](verification/m4-fairness-rollout.json) returned 20 movies and its saved record showed eligible. At the end of the audit, blue had saved all 7,181 accepted requests since restart, with zero failed or rejected writes. The later window had higher p95 latency. Differences in live traffic limit what we can attribute to the new field.

## What changes when we include older age records

We rechecked the same 6,086 first requests from December 8, 12:24–12:34 p.m. ET, on the production VM. For each of the 6,083 eligible users, we matched the response in SQLite's `recommendation_requests` table to the latest course age in `metadata_snapshots` saved by the time of the request. For this follow-up we included ages older than 24 hours. [Original audit counts](verification/m4-fairness-after.json)

Of the 1,171 eligible users with older age records, 1,158 got a fully personalized list. The other 13 were minors. Their request logs show that EASE ranked movies, the age-safety filter removed some picks, and age-appropriate popular movies filled those slots. All 13 got 20 movies. Popular replacements count against fully personalized delivery. [Request logging](src/api/request_logging.py) · [Age-safety filter](src/content_ratings.py)

| Adult age group | Eligible with age from last 24 hours | Eligible added using older ages | Fully personalized after including older ages |
| --- | ---: | ---: | ---: |
| 18–39 | 4,591 | 1,078 | 5,669 / 5,669 (100%) |
| 40+ | 262 | 80 | 342 / 342 (100%) |

The gap was zero percentage points in this follow-up, within the five-point limit. The original audit remains undetermined under its 24-hour age rule.

## Reproduce the after sample

Run this on the VM while the audit window is still within the retained rows read by the script.

```bash
cd /home/production
sudo docker compose --project-name recommendationmodel exec -T api \
  python src/audit_fairness.py --start 2026-12-08T17:24:00+00:00 --end 2026-12-08T17:34:00+00:00 \
  --serving-version sha256:6c6225654dda069b4120929b449c73a63f3c7b25dc742653ce6dc4f5537874d8
```
