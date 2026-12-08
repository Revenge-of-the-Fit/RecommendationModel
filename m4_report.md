# Milestone 4

## Fairness risks

We traced the path from user and watch data to a ranked list, then asked who might get a worse experience at each step. Users with less history, or without a profile ready in time, may get popular movies while others get personalized results. Age is relevant because access could differ across age groups. The data can be biased by which users already have a profile, whose age the service has fetched, and which movies the system previously showed them. A watch or rating only tells us about an observed outcome after exposure.

Our requirement is that adult users who are eligible for personalization have comparable access to a personalized top-20 list. We set an acceptable difference of five percentage points between ages 18–39 and 40+ before reading results. Equal access to personalization is the goal here. Enforcing the same lists across ages would conflict with age safety, and waiting longer for a profile could increase latency and LLM costs. We can improve the audit by logging whether usable personalization inputs were available at the time of the decision. This uses existing data and adds no age field to the request log.

## Fairness analysis and mitigation

**Owner** Muhammad Fouly. **Reviewer** Daniel Urbonas (review pending).

The unit is the first retained recommendation request per user in a ten-minute window. A user is eligible when the service has supported positive history or a usable profile. Delivery means HTTP 200 with 20 distinct ranked movies, an EASE or cold-start profile method, and no popularity backfill. We compare adults using the latest course metadata snapshot fetched by the request start and within the previous 24 hours. We keep missing or invalid ages visible. The audit requires at least 90% eligibility coverage, usable ages for at least 90% of eligible users, and 100 eligible adults with known outcomes in each group before reporting an observed gap. The comparison covers users who could already be personalized. We track eligibility separately because unequal access to ready profiles could still create a gap before ranking.

In the [baseline](verification/m4-fairness-before.json), all 5,663 first requests had usable delivery evidence, and zero recorded eligibility. We could join a valid age for 4,496 users (79.4%), including 4,180 adults ages 18–39 and 259 ages 40+. Age coverage was 79.5% for EASE and 66.7% for cold start. The gap was uncomputable. The serving method alone cannot show whether a fallback user could have received personalization.

The [implementation](src/services/recommendation.py) adds `personalization_eligibility` to the [existing request log](src/api/request_logging.py). It uses the inputs already checked during ranking. When a ranking attempt exceeds the deadline, the fallback preserves eligibility if the service established it. If the service skipped ranking or could not establish eligibility, it records `unknown`. This adds one short field and no metadata lookup to the request path.

The [audit script](src/audit_fairness.py) reads SQLite on the VM and produces aggregate counts. Use a UTC start and end, and pass the recorded serving version to isolate a release. The output reports missingness, whether retained rows bracket the window, and p95 API latency. The analysis covers retained backend requests. Requests that failed before reaching the backend or whose log could not be saved can be absent.

We [rolled out the change](verification/m4-fairness-rollout.json) on December 8 at 17:23 UTC. Green handled traffic while blue restarted. Blue passed the age-safety checks and loaded the same model, training snapshot, and ranking policy. We switched back after checking a saved request. The gateway returned 20 movies, and the corresponding SQLite record said the request was eligible.

| Measure | Before | After |
| --- | ---: | ---: |
| First retained requests | 5,663 | 6,086 |
| Usable eligibility | 0 (0%) | 6,086 (100%) |
| Valid age at request start | 4,496 (79.4%) | 4,913 (80.7%) |
| p95 API latency | 45.0 ms | 57.1 ms |

In the [post-deployment audit](verification/m4-fairness-after.json), 6,083 users were eligible and three were ineligible. Of the eligible users, 4,912 (80.7%) had valid ages. All 4,591 eligible users with known ages 18–39 and all 262 ages 40+ received a full personalized list. The 1,171 eligible users without usable ages keep the fairness gap uncomputable under our coverage rule. Age was observed for 80.8% of EASE users and 69.7% of cold-start users, so the missing ages may affect the comparison.

At the end of the audit, blue had saved all 7,181 requests it accepted since restart, with zero failed or rejected writes. p95 was 12.1 ms higher in the later window. The windows used different live traffic, so the comparison cannot isolate the effect of adding the log field. This change improves our ability to audit fairness without collecting more demographic data.

To rerun the post-deployment sample on the VM:

```bash
cd /home/production
sudo docker compose --project-name recommendationmodel exec -T api \
  python src/audit_fairness.py --start 2026-12-08T17:24:00+00:00 --end 2026-12-08T17:34:00+00:00 \
  --serving-version sha256:6c6225654dda069b4120929b449c73a63f3c7b25dc742653ce6dc4f5537874d8
```
