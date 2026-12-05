# Postmortem: Explicit Movie Recommendations Served to Minors

**Date written:** 2026-12-03
**Severity:** SEV2 (quality issue on the INCIDENT_RESPONSE.md scale: acknowledge within 12 hours, recover within 2 working days). Both targets were met.
**Incident Manager:** Sara Santini
**Responding Engineer:** William Blackwood
**Postmortem meeting:** Dec 3rd 7:30pm ET
**Blameless format:** This review focuses on systems and process, not individuals.

## 1. Summary

Course staff emailed the team reporting that our recommendation model was recommending explicit and R-rated movies to children. Investigation confirmed the model had no concept of content ratings or an age-based filter. Before mitigation, 258 of 500 sampled recommendations to known minors (51.6%) exceeded the user's age limit. A temporary containment was deployed on the production box at 10:28 PM ET on Tue, Dec 1 (about 2 hours after the incident report), stopping the bad recommendations while keeping service up. A permanent age-based content filter was deployed and verified, and reported to the team on Wed, Dec 2 at 11:05 PM ET (see Section 4).

## 2. Impact

- **Who was affected:** Users with a known age under their content limit, and users with unknown age.
- **Severity of harm:** Explicit movies surfaced to minors; externally reported by course staff.
- **Measured exposure (baseline sample):** 258 of 500 sampled recommendations for known minors were above the user's age limit. Sample window: 2026-12-01 04:38 to 05:42 UTC (Mon, Nov 30, 11:38 PM to Tue, Dec 1, 12:42 AM ET), i.e. before the report, so exposure predates detection.
- **Availability:** No downtime. Service was kept up throughout mitigation.
- **Data loss / security:** None identified.

## 3. Detection

- **How detected:** Email from course staff (external report). Not caught by our own monitoring or testing.
- **Time of report:** Tue, Dec 1, 8:30 PM ET, during class (class ended around 8:40 to 8:45 PM).
- **Time to detect:** Unknown start; the baseline sample shows the problem existed at least by 11:38 PM ET on Mon, Nov 30.

## 4. Timeline

| Time | Event |
|---|---|
| Tue, Dec 1, 8:30 PM | Course staff email received reporting explicit recommendations to kids. Incident declared; Sara Santini is Incident Manager, William Blackwood is Responding Engineer. |
| 8:47 PM | Sara creates the dedicated Slack incident channel `#incident-model-recommending-r-movies-to-children` and the response moves there. |
| 8:49 PM | William proposes checking whether user age is available; goes into the box to inspect available data and whether incoming data changed. |
| 8:51 PM | Sara confirms from the code that users have an age field, but notes there are no movie ratings or adult-content flag. |
| 8:56 PM | Options discussed: refuse to serve minors entirely (fast, but could look like an outage) vs. add an age-tiered content filter (12 and under: G/PG; 13-17: PG-13 and under; 18+: none; unratable treated as R). |
| 9:00 PM | William estimates 1-2 hours to add ratings to the dataset. |
| 9:01 PM | William proposes interim containment: curated list of ~50 PG movies, return a random 20 for all users under 18. Sara agrees. |
| 9:03 PM | Agreed permanent fix: enrich movie dataset with content ratings from another source, then add an age-based content filter. William notes production storage is full (unrelated to this incident) and mitigates it in parallel. |
| 9:12 PM | Sara opens tickets #67 (temporary containment) and #68 (permanent filter). |
| 10:28 PM | Temporary fix live on the box (no PR; box-only). **Incident declared mitigated** by Sara the next morning: bad recs stopped, traffic still served. |
| Wed, Dec 2, 7:34 AM | Sara confirms mitigation time of 10:28 PM and plans postmortem after the content filter lands. |
| Wed, Dec 2, ~11:02 PM | Evidence for #67 posted: before containment, 258/500 sampled recs to known minors were over the age limit. After containment, all 54 requests from minors and unknown-age users received 20 PG movies. Verified on both serving slots and the public gateway. |
| Wed, Dec 2, 11:05 PM | Permanent fix (#68) deployed and verified on both serving slots and the public gateway. Audit of 2,000 recorded production requests: all 440 movies returned to known minors had an eligible US rating; both unknown-age requests got 20 G/PG movies; filter replaced 327 movies across the 24 minor/unknown requests and still returned full lists. Timeout/default-movie fallback path also filtered. |
| Wed, Dec 2, 11:05 PM | Incident resolved. |

**Key durations:** Report to incident declared: 17 minutes (8:47 PM). Report to mitigation: 1 h 58 min. Report to permanent fix reported: about 1 d 2 h 35 min.

## 5. Mitigation and Resolution

**Dedicated incident channel:** After declaring an incident, Sara created a dedicated Slack channel, `#incident-model-recommending-r-movies-to-children`, with a named Incident Manager and Responding Engineer. Triage, the decision between mitigation options, ticket creation, evidence, and the mitigated/resolved declarations all happened in that one channel, giving the team a single timestamped record of the response.

**Temporary containment (#67):** Minors and users with unverifiable age are served from a fixed list of 50 PG movies, each backed by a studio source. Deployed only on the production box, intentionally not merged to the repo since it was superseded.

**Permanent fix (#68):** Movie dataset enriched with US content ratings; age-based content filter applied to personalized recommendations. Ineligible movies are replaced while keeping the full list size. The same rule applies to the fallback path used when a request times out. Unknown age is treated conservatively (G/PG only).

## 6. Root Cause Analysis

**Direct cause:** The recommender ranked and served movies with no content-rating data and no age-based filter, so adult titles could be returned to any user regardless of age.

**Contributing factors:**

- The movie dataset had no ratings or adult-content flag.
- User age was available but not used in recommendation logic.
- No pre-launch safety/content review or test for age-appropriateness.
- No monitoring that would have caught inappropriate recommendations ourselves.


## 7. What Went Well

- A very fast response and time to close (well within the SLAs we defined).
- Fallback PG movie recommendation was a great temporary mitigation; We could continue recommending to this group and stop the bad recommendations right away. 

## 8. What Went Poorly

- Detected externally instead of by the team.
- Discovered a storage issue during the incident.

## 9. Lessons Learned

- We should have deployed the monitoring/alerting on storage.
- Age was available to us already but we didn't use it. We should have analyzed all the features we had available to us. Oversight on our end.