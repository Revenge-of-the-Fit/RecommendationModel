# M4 safety: explicit titles reaching a minor whose recorded age is wrong

## Hazard analysis

We traced the path from a user's age record to the slate they receive: course age record, age band, age filter, ranked slate. We listed the harms to minors at each step, scored each failure mode with a failure modes and effects analysis (FMEA), and chose the highest-scoring one that we could control cheaply and measure with our own telemetry. Scores are the team's judgment on a 1–10 scale. The risk priority number (RPN) is severity × occurrence × detection difficulty.

| | |
|---|---|
| **Who is affected** | Minors whose recorded age says 18 or over because the entry is wrong, for example a typo or a false age. A missing age is already handled: it takes the most restrictive path. A stale age is not a path to this failure, because ages only rise, so an old record understates the user's age. |
| **Failure mode** | The user lands in the `adult` band. The age filter never runs for that band, so the model's picks reach them unfiltered. |
| **Effect** | A minor is served an NC-17 title. NC-17 is the strictest US rating class. |
| **Severity** | 9: explicit content shown to a child. |
| **Occurrence** | 2: 0 of 19,782 adult-band slates in the baseline sample contained an NC-17 title (under 0.15 per 1,000 slates at 95% confidence). We do not know how many minors are mis-aged. |
| **Detection difficulty** | 8: we cannot verify a user's true age. Our audit only sees the band the service assigned. |
| **RPN** | 144 before. |
| **Current control** | Age filter (issue 68). It works only when the recorded age is right. |
| **Proposed control** | Withhold a frozen list of NC-17 titles from every age band, including adults. |
| **RPN after** | 72: occurrence falls to 1 because the titles can no longer be served. Detection difficulty is unchanged. |

Other failure modes we considered and did not pursue here: a wrong certification in the rating snapshot (we cannot observe this without an independent source), a stale age (it errs toward the restrictive side), and the 62% of titles with Unknown ratings (this restricts minors' choice and does not put them at risk).

## Frozen list

The [list](src/content_blocklist.csv) holds the 9 titles the snapshot rates NC-17: Bad Education (2004), Crash (1996), In the Realm of the Senses (1976), Kids (1995), Orgazmo (1997), Paris, France (1994), Showgirls (1995), The Cook, the Thief, His Wife & Her Lover (1989) and The Evil Dead (1981). Each row records the rating, the source (Wikidata property P1657) and the region (US). The ratings come from Wikidata, so we also checked each title's US rating by hand on 2026-12-10, and all 9 are verified NC-17. The catalog has two films named Crash. The list holds only `crash+1996` (IMDb `tt0115964`, NC-17). The R-rated `crash+2004` (IMDb `tt0375679`) is a different catalog entry and is not blocked. A test requires the list to equal the snapshot's NC-17 titles exactly.

## Baseline telemetry

Read-only audit of 20,000 persisted successful requests, 2026-12-11 01:06–01:37 UTC, one serving version, run with [the auditor](src/audit_content_safety.py). [Evidence](verification/m4-safety-before.json)

| Band | Requests | Slates with a listed title | Titles replaced by the age filter |
|---|---:|---:|---:|
| adult | 19,782 | 0 | 0 |
| 13 to 17 | 112 | 0 | 1,569 of 2,240 |
| under 13 | 100 | 0 | 1,711 of 2,000 |
| unknown age | 6 | 0 | 89 of 120 |

The adult band is where a mis-aged minor would be, so its zero is our estimate of their exposure. It is a proxy, because a minor's watch history could lead to different slates. The sample covers about 31 minutes of probably automated traffic, and it measures what was recommended, not what anyone watched. We have no ground truth for age.

## Control

[`ContentPolicy`](src/content_ratings.py) removes listed titles from every slate before it is served, including EASE, cold start, popularity and the deadline fallback, and fills the gaps from catalog popularity so slates stay at 20. Adult slates with no listed title are returned unchanged. The model-health endpoint reports a `blocklist_version` hash. The rule adds a set lookup per request. The cost to adults is 9 of 2,569 titles (0.35%), none of which the baseline served to an adult. The rule does not cover R-rated titles, which a mis-aged minor can still receive.

## After deployment

The [milestone report](m4_report.md#safety-analysis-and-mitigation) summarizes the [post-deployment audit](verification/m4-safety-pr75-after.json) and the [rollout checks on both slots](verification/m4-safety-pr75-rollout.json).
