# Milestone 4 - Fairness, Security, Safety, and Feedback Loops

## Fairness risks

To start, we looked at what happens when two users ask for recommendations and only one gets a personalized list. A user with a short watch history or a profile that takes longer to load can end up with a generic list. The watches and ratings we use are also influenced by what we have already recommended, and our course age records are more current for some users than others. These differences matter to viewers because they can affect who gets useful recommendations. They also matter to the team because age determines which movie restrictions we apply.

We chose age as the protected attribute for this audit. We wanted eligible adults in both age groups to have a similar chance of getting personalized recommendations while still protecting viewers whose recorded age is missing or unreliable. Waiting longer for profiles could give more new users a personalized list. It could also increase latency and LLM costs. We set a requirement that the rate of fully personalized top-20 delivery for eligible adults ages 18–39 and 40+ should differ by at most five percentage points. Logging eligibility separately from the response gives us a way to check that requirement using the course age records we already have. [Fairness audit details](M4_FAIRNESS.md)

## Fairness analysis and mitigation

**Owner** Muhammad Fouly

**Reviewer** William Blackwood ([review on PR #73](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/73#pullrequestreview-6270517633))

We used each user's first retained recommendation request in two ten-minute windows. We counted a user as eligible when the service had usable positive history or a ready preference profile. A fully personalized result was a successful list of 20 distinct movies ranked by EASE or a preference profile, with zero popularity replacements. The audit needed both that serving outcome and a course age on file when the request began. We used a 24-hour freshness rule for age. The logs give us the list the API returned. Whether the product displayed it or the viewer watched or rated a movie is outside this measure. [Audit implementation](src/audit_fairness.py) · [Method and coverage rules](M4_FAIRNESS.md)

At baseline we had usable ages for 4,496 of 5,663 users, but eligibility was missing from the request logs. On December 8, we deployed a change that records eligibility using inputs the service already had. Known eligibility went from **0 of 5,663** to **6,086 of 6,086**. All 6,083 eligible users had an age on file. Of those, 1,171 records were more than 24 hours old, leaving 4,912 usable ages (80.7%). Age records were less often current for cold-start users than for EASE users. With usable ages, all 4,591 eligible adults ages 18–39 and all 262 ages 40+ received fully personalized lists. The audit's 90% age coverage requirement was unmet, so the gap under the original requirement remains undetermined. [Eligibility logging](src/services/recommendation.py) · [Rollout evidence](verification/m4-fairness-rollout.json) · [Before](verification/m4-fairness-before.json) · [After](verification/m4-fairness-after.json)

As a follow-up, we included older course ages that were already on file when the request arrived. Both adult groups had 100% fully personalized delivery, with 5,669 of 5,669 users ages 18–39 and 342 of 342 users ages 40+. The 13 eligible users with older ages who received popular replacements were minors. This follow-up gives a zero-point gap under the broader age rule. We would keep reporting coverage and freshness alongside the gap because the result depends on which age records are suitable for the audit. Blue saved all 7,181 accepted log records with zero failed or rejected writes. API p95 went from 45.0 to 57.1 ms in the two windows. Differences in traffic limit what we can attribute to the logging change. [Follow-up method and counts](M4_FAIRNESS.md#what-changes-when-we-include-older-age-records)

## Safety risks

We used a failure modes and effects analysis to trace the recorded age from the course data through the age band and into the final list. We compared failures by severity, occurrence, and how hard they would be to detect. If somebody under 18 has an incorrect adult age on file, they enter the adult band and could be shown an NC-17 title. That is difficult for us to detect because a valid-looking age record can still be wrong. We chose to block the nine known NC-17 titles across all age bands so that this protection also applies when an age has been recorded incorrectly. [Hazard analysis and scores](M4_SAFETY.md#hazard-analysis)

## Safety analysis and mitigation

**Owner** Sara Santini

**Reviewer** William Blackwood ([review on PR #75](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/75#pullrequestreview-6300437895))

We checked which of the nine listed titles appeared in 20,000 successful requests on December 11. The baseline was collected from 01:06 to 01:37 UTC. If a minor has an incorrect adult age, the service treats them as an adult, so we paid particular attention to the adult band. We found zero lists with a blocked title in the full sample, including all 19,782 adult lists. The request log gives us the band the service used and the titles it served. The user's true age and what they watched remain outside the audit. [Auditor](src/audit_content_safety.py) · [Baseline data](verification/m4-safety-before.json)

We deployed a list of nine titles that the content policy removes from both ranked candidates and replacements for every age band. Both API slots reported the same blocklist version and passed probes for the nine titles. We used the same audit again from 13:38 to 14:25 UTC. In 20,000 lists, including 19,762 adult lists, zero contained a listed title. Every list had 20 recommendations and there were zero adult removals. API p95 was 48.0 ms before and 47.6 ms after, across different traffic windows. [Content policy](src/content_ratings.py) · [Rollout receipt](verification/m4-safety-pr75-rollout.json) · [Post-deployment audit](verification/m4-safety-pr75-after.json)

The probes show what happens if the policy encounters one of the nine titles. With zero hits in both production windows, we could measure list length and latency, while the change in exposure remains unknown. The tradeoff is that adults also lose access to these nine recommendations. R-rated movies remain outside the blocklist. [Safety analysis](M4_SAFETY.md)

## Feedback loop risks

We traced how EASE rankings can influence viewing and how those views return through Kafka to a training pipeline that selects movies using prior model popularity. Early visibility can give popular titles more training data and reduce discovery for viewers who prefer less common titles. External discovery and existing demand can also drive watches. A bounded promotion of a similarly scored, less popular title can reduce concentration in the most visible ranks. [World–machine diagram and analysis](M4_FEEDBACK_LOOP.md#anticipated-risk)

## Feedback loop analysis and mitigation

**Owner** William Blackwood

**Reviewer** Sara Santini ([PR #72](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/72))

We froze a cohort of 53 popular titles and audited 3,166 baseline and 7,273 post-deployment EASE responses using the same model weights. At baseline the cohort occupied 83.94% of top-10 positions and accounted for 55.08% of later retained watch pairs, a pattern consistent with popularity reinforcement. After age filtering, the deployed rerank can move one scored title outside the cohort from ranks 11–20 to rank 10 within a 10% relative score margin. The swap preserves top-20 membership and can give the promoted title more visibility at the cost of a lower model score at rank 10. [Audit method](src/audit_feedback_loop.py) · [Baseline](verification/m4-feedback-baseline-2026-12-05.json) · [Rerank](src/feedback_rerank.py) · [Rollout](verification/m4-feedback-rollout-2026-12-05.json)

Top-10 concentration fell to 82.66%. Reversing the 1,193 logged swaps on the same post-deployment slates showed a 1.64 percentage-point reduction due to the rerank. One-hour HitRate@20 fell from 56.35% to 2.28%. The windows were nearly 14 hours apart, and the later window had substantially fewer retained watch pairs per user. The comparison leaves the effect on viewing quality and future training unresolved. [Post-deployment evidence](verification/m4-feedback-post-2026-12-05.json)

## Security risks

We used STRIDE to follow public requests through the gateway, both API slots, the profile worker, course metadata, and the paid LLM. At each boundary we asked what the caller could control and what work the request could create. A request supplies a user ID, while ownership of that account remains unverified. The main concern was that work for many distinct users could continue after the API had returned a fallback. Caching and per-user deduplication help when the same user comes back. Across different users, that preparation can still compete with work for legitimate signups.

We chose a shared budget so both API slots draw from the same allowance for public preparation. Requests that exceed the allowance can still get age-filtered recommendations, and preparation backed by signup, watch, or rating events has its own path. [Data flow and STRIDE findings](M4_SECURITY.md#anticipated-risk)

## Security analysis and mitigation

**Owner** Daniel Urbonas

**Reviewer** William Blackwood ([review on PR #78](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/78#pullrequestreview-6309239943))

We audited missing-user lookups, cold-start fallbacks, and API latency in two ten-minute production windows. The lookup rate counts missing IDs from course metadata fetches per 1,000 retained backend requests. Those fetches can come from background work and retries. A real new account or a delay at the metadata provider can also generate a missing lookup. The baseline established how often those lookups occurred. Their source and any effect on serving remained unknown. [Telemetry audit](src/audit_cold_start.py)

On December 11, we deployed the shared budget to both API slots and the Kafka consumer. The two slots can start four new public preparations in total per 60-second window. Requests above that budget get the usual age-filtered fallback. We also stopped request logging and recommendation-result events from queuing the same work outside the budget. Signup, watch, and rating events retain their background path. Each slot kept its weights, catalog, and other ranking settings. [Shared budget](src/storage/live.py) · [Rollout and live verification](verification/m4-security-rollout.json)

| Measure | Before, 07:28:58–07:38:58 UTC | After, 08:59–09:09 UTC |
| --- | ---: | ---: |
| Retained successful requests | 3,284 / 3,284 | 2,987 / 2,987 |
| Missing-ID lookups / requested lookups | 170 / 2,173 | 43 / 338 |
| Missing-user lookups per 1,000 requests | 51.77 | 14.40 |
| Cold-start fallbacks | 0 | 2 (0.067%) |
| Ordinary budget deferrals | Unavailable | 0 |
| API p50 / p95 / p99 | 19.63 / 41.91 / 52.92 ms | 17.73 / 36.57 / 45.31 ms |

Both telemetry tails covered their respective windows. The baseline could omit requests because it had cumulative logging failures. In the after window, all 2,987 accepted writes persisted, 40 readiness checks passed, and Kafka cursors advanced. No ordinary request attempted preparation in either window. The two later fallbacks had no description or positive history. We also ran six controlled requests across both slots. Four were admitted and two were deferred, and all six returned 20 movies. The two deferred responses took 38.02 and 3.77 ms. [Before](verification/m4-security-before.json) · [After](verification/m4-security-after.json)

The first follow-up ran during Kafka replay, so we waited for ingestion to catch up and reported that window separately. We also raised the background SQLite wait from one to ten seconds during rollout. While the lookup rate per request fell, the share of lookups that were missing rose from 7.82% to 12.72%. Changes in traffic, job selection, and storage limit what we can attribute to the budget. The controlled requests show that the shared limit worked. How much it delays personalization during a burst of legitimate cold starts remains unmeasured. [Transition sample](verification/m4-security-transition.json) · [Threat model, methods, and results](M4_SECURITY.md)

## Incident postmortem

On December 1, course staff told us at 20:30 ET that children were receiving explicit movie recommendations. Sara Santini led the incident and William Blackwood handled the engineering work. By 20:47 ET, we were coordinating in one Slack channel. To start, we checked which information the service already had. User ages were available, but the recommender did not use age or film certification to select titles. We kept the service available by giving minors and users of unknown age 20 movies from a temporary list of 50 studio-sourced PG titles. The list went live at 22:28 ET, 1 hour and 58 minutes after the report. [Incident timeline](postmortem-incident-2026-12-01.md) · [Containment issue](https://github.com/Revenge-of-the-Fit/RecommendationModel/issues/67)

For the permanent fix, we added US film certifications so the service could keep age-eligible ranked movies and fill the remaining positions with suitable replacements. We applied the same rule when a request ran out of time. Deployment checks confirmed the filter at 00:56:37 UTC on December 3. Each slot passed ordinary and deadline-fallback probes for children, teenagers, and users of unknown age. The public gateway also passed the ordinary probes, and every check returned 20 distinct eligible movies. We announced resolution at 23:05 ET on December 2. [Permanent implementation](https://github.com/Revenge-of-the-Fit/RecommendationModel/pull/69) · [Rollout and audit evidence](M4_CONTENT_SAFETY.md#production-results)

Each audit window contained 2,000 retained HTTP 200 responses. The table counts movie appearances in the recommendations delivered to known minors.

| Production sample (UTC) | Known over age limit | Unknown certification | Lists shorter than 20 |
| --- | ---: | ---: | ---: |
| Dec 1, 04:38–05:42, before containment | 258 / 500 | 64 | 0 / 25 |
| Dec 2, 17:55–17:59, temporary PG list | 0 / 680 | 274 | 0 / 34 |
| Dec 3, 00:57–01:00, permanent filter | 0 / 440 | 0 | 0 / 22 |

During containment, all 54 sampled requests from minors and users of unknown age received full lists from the allowlist. Both slots and the gateway passed direct PG probes. The audit catalog independently matched 406 of 680 movie appearances for known minors to PG. The other 274 were covered by the studio sources on the allowlist. In the permanent sample, the two unknown-age requests each received 20 G or PG movies. We replaced 327 titles across 24 requests from minors or users of unknown age and kept all 24 lists at 20. These counts tell us what the service returned during the sampled windows. [Per-group counts and probe details](M4_CONTENT_SAFETY.md#production-results)

At our December 3 blameless postmortem, we found that clear roles and one place to coordinate helped us respond quickly. We had a readiness alert, but the service could stay healthy while returning unsuitable movies. A separate storage problem also made diagnosis harder. We updated the plan to require age-suitability probes on both slots, including the deadline fallback. We also added before-and-after samples, a record of the response timeline, and a requirement to keep traffic on a verified protected slot if a check fails. [Full postmortem](postmortem-incident-2026-12-01.md) · [Updated response plan](INCIDENT_RESPONSE.md#after-the-incident)

## Reflections for the final debrief

The most challenging part of the service was keeping protections in place across both slots and all the ways a request could return recommendations. Testing an ordinary ranked list would have left the timeout path unchecked. If we were to do this again, we would test the titles returned by each path before the first release and monitor age suitability alongside availability. We would also schedule before-and-after measurements at comparable times so changes in ordinary viewing are easier to separate from changes we deploy.

For teamwork, naming a lead and using one Slack channel helped us make and record decisions during the incident. On future projects, we would agree on production windows, who will review each change, and where the evidence will go before beginning the rollout. This would give teammates more time to review the findings and make it easier to see which version was running when each sample was collected.
