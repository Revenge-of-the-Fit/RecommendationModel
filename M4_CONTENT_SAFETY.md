# Age-based movie recommendations

Issue 67 contained the incident with a fixed list. Issue 68 replaces that list with individual US film certifications. Both API slots use the same final check for EASE, LLM cold start, ordinary popularity and the gateway's fast retry. With an expired budget, the service skips ranking and reads a precomputed list of eligible catalog movies. A retry reaching another slot gets the same protection. [Serving](src/services/recommendation.py) · [Selection policy](src/content_ratings.py)

| Recorded age | Eligible US ratings |
|---|---|
| Under 13 or unknown | G, PG |
| 13 through 17 | G, PG, PG-13 |
| 18 and over | All, including Unknown, except the 9 NC-17 titles in [the frozen list](src/content_blocklist.csv), which no user receives |

The latest locally stored course user snapshot takes precedence over the original course user file. A missing age, rejected newer record or unreadable age store takes the most restrictive path. An adult's ordinary ranking stays in order, apart from those 9 titles, which we remove and replace from catalog popularity. For restricted lists we retain eligible ranked items, then fill empty positions from catalog popularity using unseen movies. An empty ranking uses the age-appropriate default pool, which can re-offer a previously seen movie once per slate if the unseen pool runs out. A shortage of eligible candidates yields a shorter list. Zero eligible candidates makes the slot unavailable so the gateway can try its other slot.

## Certification data

The checked-in course movie fixture and offline catalog lack a US certification. The importer recognizes explicit US release certifications and MPA fields in stored course snapshots. Its secondary source joins the catalog's exact IMDb ID to Wikidata's US MPA rating. We keep the source identifier and observation time. Unmatched IDs, ambiguous editions and conflicting ratings stay Unknown. We make no inference from genre, title or audience rating. The API loads the resulting catalog at startup. Fresh metadata can be collected and reviewed in a new snapshot release without adding a ratings-service call to a recommendation. [Importer](src/enrich_content_ratings.py) · [Snapshot](src/us_content_ratings.csv) · [Movie metadata collection](src/services/metadata.py)

The release snapshot covers 2,569 course movies. **969 (37.72%) have a known rating and 1,600 (62.28%) are Unknown.** All 969 known ratings in this snapshot came from Wikidata. For example, the IMDb ID for *Shrek* (2001) is `tt0126029`, which matches a US rating of PG. There are 83 G, 238 PG, 232 PG-13, 407 R and 9 NC-17. That leaves 321 distinct titles for a child and 553 for a teenager. These are catalog counts. Traffic can have a different distribution.

Wikidata publishes structured data under CC0. The rebuild queries sequential batches, pauses between them and retries throttled requests. TMDB's US release dates are another possible source and its developer use has attribution requirements. OMDb also requires an API key. Neither service is needed to serve the release snapshot. [Wikidata MPA property](https://www.wikidata.org/wiki/Property:P1657) · [Wikidata terms](https://www.wikidata.org/wiki/Wikidata:Copyright) · [Query service limits](https://www.mediawiki.org/wiki/Wikidata_Query_Service/User_Manual) · [TMDB developer FAQ](https://developer.themoviedb.org/docs/faq) · [OMDb access](https://www.omdbapi.com/apikey.aspx)

To refresh, run the following with the mounted course movie table that includes IMDb IDs. Review changes in coverage and individual assignments, rerun evaluation, and release the new snapshot with the code. The serving identity includes its SHA-256.

```bash
python src/enrich_content_ratings.py --catalog "$DATA_DIRECTORY/movies.csv.gz" \
  --course-db "$STORAGE_PATH" --output /tmp/us_content_ratings.csv
python src/evaluate.py --data-dir "$DATA_DIRECTORY" --fixed-parameters --top-k 10 \
  --output /tmp/content-filter-evaluation.json
```

The evaluation command uses the checked-in snapshot. To evaluate a refresh, first put the reviewed CSV at `src/us_content_ratings.csv` in the evaluation checkout.

## Offline replay

We trained EASE once using the fixed production parameters and compared the two policies on the same held-out ratings. NDCG@10 changed from **0.202115 to 0.201436** across 955 users (−0.000679). Among 942 adults it stayed at 0.201781. Among seven children it rose from 0.115380 to 0.155595, and among six teens it fell from 0.355689 to 0.200728. Thirteen minors is too few to generalize either subgroup effect. Fifty cold-start users lacked evaluable held-out interactions. Separate service tests exercise the cold-start and deadline paths. [Results and input hashes](verification/m4-content-filter-offline.json) · [Regression tests](tests/test_content_ratings.py)

## Production results

Before containment, 258 of 500 movie recommendations returned to known minors (51.6%) exceeded the user's age limit. After the permanent filter went live, all 440 movies returned to known minors had an eligible certification. We audited each film appearance in a returned list, so a film recommended twice counts twice. Each sample contains 2,000 persisted requests, all with HTTP 200. [Audit implementation](src/audit_content_safety.py)

| Production sample (UTC) | Requests from known minors | Movies returned to minors | Known over limit | Certification unknown | p95 API latency, all requests |
|---|---:|---:|---:|---:|---:|
| Dec 1, before containment | 25 | 500 | 258 | 64 | 35.3 ms |
| Dec 2, temporary PG list | 34 | 680 | 0 | 274 | 55.2 ms |
| Dec 3, permanent filter | 22 | 440 | 0 | 0 | 50.9 ms |

For temporary containment, we served 20 movies from a list of 50 titles recorded as US PG, each with a studio source. The separate catalog used for the audit also identified 30 of those titles as PG and listed the other 20 as Unknown. Across the 680 recommendations to known minors, that gave us 406 independently matched PG appearances and 274 without a match. [Temporary list and studio sources](https://github.com/Revenge-of-the-Fit/RecommendationModel/blob/311cba18b44c2fdf8e35bdad0adc1cd8c0ba3552/src/services/curated_pg.csv)

With the permanent filter, we replaced 147 ranked movies for children under 13, 154 for teens and 26 for users whose age was unknown. All 40 movies returned to the two unknown-age requests were G or PG. Every sampled list still contained 20 movies. Both slots also passed explicit fast-fallback probes for all three restricted age groups, each returning 20 distinct eligible movies.

The permanent sample covers about three minutes of recorded responses. It measures recommendations served. Establishing what users watched would require separate viewing data. Traffic and user mix varied across samples, so the p95 difference cannot isolate the cost of the filter.

## Production evidence and rollout

Build a release from the committed incident branch with `python scripts/package_content_filter.py inc68-release.tar.gz`. Copy the archive to the VM, then run the following in Bash. The operator can capture temporary evidence after a local Git checkout change and until the permanent code replaces the running slots.

```bash
cd "$HOME"
release_dir=$(mktemp -d "$HOME/inc68-release-XXXX")
tar -xzf "$HOME/inc68-release.tar.gz" -C "$release_dir"
cd "$release_dir/inc68"
bash scripts/capture_content_safety.sh temporary
set -o pipefail
sudo bash scripts/deploy_content_filter.sh 2>&1 | tee "$HOME/inc68-deploy-$(date -u +%Y%m%dT%H%M%SZ).log"
```

The deployment lock protects the existing blue/green workflow. The script builds on the running images, verifies children, teens and unknown ages on the standby slot, switches traffic with persisted probes, updates the former primary and restores the original routing. It saves the old images under release-specific tags. After verifying the APIs, it updates monitoring and appends the age-safety panel below the existing live panels. The installer backs up the original dashboard in /var/backups/recommendationmodel. If only the panel needs attention, rerun the deployer with --dashboard-only. Kafka and the history-pruning container keep running. On a failure, inspect the last successful step and `/health/routing`; the verified slot can continue serving. A rollback must use a previously verified protected image. The local stock of temporary list files can remain in old image layers for rollback. The permanent serving path has no reference to them.

Run `bash scripts/capture_content_safety.sh permanent` after enough ordinary requests have arrived. For the pre-containment comparison, use a verified time on the old version. For this incident, `bash scripts/capture_content_safety.sh before --before 2026-12-02T01:00:00+00:00` samples traffic before the 01:30 UTC diagnostics showed the old revision. The cutoff describes the sample, not the incident start. The auditor seeks by approximate insertion order and checks each sampled timestamp. Review the reported time bounds, request counts and serving versions. If a sample straddles a rollout, select an earlier cutoff or wait for more post-deployment traffic. The capture script publishes a permanent directory only after both slots confirm the release policy and the sample contains traffic from the verified serving versions after both slots started. Keep the notification, team acknowledgement, deployment log and capture directories in the private incident record.

If the standby passes the age checks and the switch reports a missing request record, check the gateway's `/health/routing` and the standby's `/health/storage`. To continue the same release, use the current deployer with `--resume RELEASE_DIRECTORY ORIGINAL_PRIMARY`. For the December 2 rollout the original primary was blue. The command verifies the extracted bundle and the existing image IDs, keeps the staged standby running, and retries the ordinary switch, which requires a newly persisted request. On another receipt timeout it prints the slot's writer status and checks the request ID from both the API container and the switch verifier. Record the actual before-sample time range even when its last retained row is much earlier than the requested cutoff.

Compare known over-age items, Unknown-rating items, list length, fallback use and p95 API latency across the three samples. For earlier versions, age is reconstructed using the snapshot available by request time, then the static course file. Film ratings are evaluated using the release catalog. Sampled API rows can omit lost writes and gateway-only failures. A recommendation is a potential exposure, not proof of a view or harm. Keep unknown ages and unknown ratings visible when interpreting zeros.

Grafana's **Age safety: share of ranked movies removed** panel divides removed items by initial ranked items from sampled successful requests. A list generated entirely from defaults has zero initial items. An empty denominator leaves the metric undefined. The read-only auditor also counts default fills and age-specific exposures. Certification-distribution drift uses the same movie IDs as the reference. For older M3 references, the certification baseline comes from the release snapshot. [Dashboard](monitoring/grafana/provisioning/dashboards/m3-production.json) · [Collector](src/check_data_quality.py) · [Auditor](src/audit_content_safety.py)
