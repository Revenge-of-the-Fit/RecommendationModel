# M4 popularity feedback loop

## Anticipated risk

We traced the recommendation service across the world–machine boundary. The API returns an ordered slate to the streaming product. We expect rank to influence which titles viewers notice and choose. The course stream supplies watch and rating events, and the next training run learns from a bounded selection of those events.

```mermaid
flowchart LR
    rank["Machine: EASE ranks unseen titles"] --> list["Product: returns an ordered slate"]
    list --> choice["World: viewers choose titles to watch or rate"]
    demand["World: existing demand and other discovery paths"] --> choice
    choice --> events["Telemetry: Kafka watch positions and ratings"]
    events --> train["Machine: sample interactions and retrain EASE"]
    prior["Machine: prior EASE popularity selects the movie pool"] --> train
    train --> rank
    train --> prior
```

[Recent-data preparation](src/prepare_recent_data.py) selects its movie pool using the previous artifact's popularity, with movie ID as a tie-break. It then selects recent watch and rating events in that pool and favors active users when applying its user cap. [EASE](src/recommender.py) learns from positive histories, breaks score ties by popularity, and excludes titles with zero positive training popularity. A title with early visibility can therefore collect more feedback and be more likely to enter future models. Viewers who prefer less common titles and the rights holders of those titles could lose discovery opportunities. The effect depends on users actually seeing and acting on the slate, and on the amount of interaction data created outside recommendations.

For [issue 59](https://github.com/Revenge-of-the-Fit/RecommendationModel/issues/59), the [serving policy](src/feedback_rerank.py) considers one swap after age filtering. If rank 10 contains a scored EASE title from the frozen popular cohort, the first scored title outside the cohort at ranks 11–20 may replace it. The candidate must score at least `rank_10_score - 0.10 × abs(rank_10_score)`. We fixed the 10% relative margin before deployment to limit the score tradeoff while accommodating the scale of each slate. The swap preserves all slate members and skips titles added by the safety fallback. The serving manifest records the cohort hash and margin, and the request log records the prior rank of any promoted title.

## Baseline and comparison plan

The [read-only audit](src/audit_feedback_loop.py) uses persisted successful API responses with 20 distinct ranked IDs, `serving_method=ease`, and the selected model and serving hashes. It samples requests started and completed in a fixed half-open UTC window and deduplicates identical user, response timestamp, and slate tuples. The default is a 10-minute window ending 65 minutes before capture, allowing a full hour of follow-up and about five minutes for ingestion. The output records the actual window, versions, excluded rows, per-partition time bounds, and sampling limits.

Freeze the top 10% of the baseline model's positive-popularity titles, rounding up and breaking ties by movie ID. Popularity is the fraction of the model's training users with a positive interaction for that title. Save the JSON with the exact cohort and model hash. Use `--cohort-from` with that saved JSON for the post-deployment run.

| Measure | Data and calculation |
| --- | --- |
| **Primary: top-10 concentration** | Count positions 1–10 occupied by a frozen-cohort title and divide by all top-10 positions in the sample. |
| Subsequent-watch concentration | Count distinct sampled user/movie pairs with a retained Kafka watch strictly after any sampled response for that user and before one hour elapsed. Divide cohort pairs by all qualifying pairs, including watches outside the slate. |
| **Quality check: one-hour HitRate@20** | Use the existing subsequent-watch matcher. Divide responses with at least one of their 20 titles observed in the strict one-hour follow-up by all eligible responses. A response with no retained matching watch contributes zero. |
| Training representation | Use the slot's hash-verified archived catalog and events. Report the cohort's share of catalog titles and of distinct observed user/movie training pairs, including pairs with negative ratings. |

For the post-deployment capture, use the same frozen cohort, window length, and definitions. Prefer comparable traffic hours and the same weights and safety policy. Record the new serving identity and use a window wholly after activation. Compare the primary and quality measures in percentage points with their denominators. Capture both API and Kafka bounds before using the watch rates. The tool returns null rates when the retained telemetry fails to bracket the window, with the observed counts available for diagnosis.

Slates measure possible exposure. Kafka watch positions may be the latest retained positions for a user and movie, and a later watch may be a continuation or come from another discovery path. Bracketing checks the observed time range; compaction, missing API writes, gateway-only events, and ingestion gaps can still affect coverage. The archived training inputs predate the baseline requests, so their composition describes an earlier stage of the loop. Concentration across these signals can be consistent with reinforcement, while causal attribution and long-run effects require further evidence.

## Production baseline

On December 5, 2026, the audit enrolled responses from **07:54 to 08:04 UTC**, with watch follow-up through **09:04 UTC**. The retained API rows and both Kafka partition tails bracketed their respective windows. Of 3,204 API rows in the enrollment window, 3,166 were eligible EASE responses for 3,164 distinct users. The other 38 rows used a different serving method. All sampled EASE responses carried serving version `46c014df95f7` and model version `6f87dded4169`. The frozen cohort contains 53 of the model's 527 positive-popularity titles. [Aggregate evidence and exact cohort](verification/m4-feedback-baseline-2026-12-05.json)

| Measure | Count / denominator | Baseline |
| --- | ---: | ---: |
| Popular-cohort share of top-10 positions | 26,576 / 31,660 | **83.94%** |
| Popular-cohort share of later observed user/movie pairs | 1,790 / 3,250 | **55.08%** |
| One-hour HitRate@20 | 1,784 / 3,166 | **56.35%** |
| Popular-cohort share of titles in the verified training catalog | 53 / 2,000 | **2.65%** |
| Popular-cohort share of distinct user/movie training pairs | 4,600 / 5,628 | **81.73%** |

The same small set of titles dominated the top ranks and accounted for over half of later retained watch pairs. That pattern is consistent with popularity reinforcement. Existing demand, other discovery paths, and the age-safety policy can also shape what appears in the slates and watch records. The training snapshot covered November 20, 2026, 14:41:14–17:03:06 UTC. The frozen cohort was selected using popularity learned from that snapshot, so its high training-pair share is partly expected by construction. It provides context for how concentrated the starting model was. This sample does not establish whether these particular recommendations caused the later watches or changed the inputs to a later training run.

Use **83.94%** and **56.35%** as the primary and quality baselines for issue 59. The quality check may capture changes in what users watch after reranking. Since the proposed rerank permutes the same top-20 titles, replaying fixed watch outcomes against the same lists will produce the same HitRate@20.

### Reproduce the capture

On the VM, run from `/home/production` with `service` set to the API slot whose artifact and serving identity match the saved baseline. The example assumes the audit script has been copied to the operator's home directory.

```bash
sudo docker compose --project-name recommendationmodel exec -T "$service" \
    env PYTHONPATH=/app/src python - --end 2026-12-05T08:04:00Z \
    < "$HOME/m4-feedback-audit.py"
```

Retention and watch coalescing can change which observations a later run can recover. The committed aggregate JSON is the original capture. Request and watch records stay on the VM.

## Mitigation rollout and production measurement

This is a serving-only release. Run the [rollout script](scripts/deploy_feedback_rerank.sh) from a release containing the committed feedback code, baseline JSON, and capture and safety-probe scripts. Pass a `git diff --binary` patch against the baseline branch's merged revision for `Dockerfile`, `src/feedback_rerank.py`, `src/api/request_logging.py`, `src/models/serving.py`, and `src/services/recommendation.py`, plus the release commit SHA. The rollout checks that the active model and serving hashes match the baseline. It uses the existing model-update lock and routing switch, lets the age-safe standby serve during the primary restart, and returns traffic to the primary with the original model weights. It verifies the new serving hash, unchanged certification policy, and the public response before writing the rollout receipt. The previous primary image and the verified standby remain available for recovery.

If the switch stops after the replacement starts, use `--resume blue` or `--resume green` for the original primary slot, with the original release patch and SHA. Resume checks the running image and the retained baseline serving manifest, then asks the regular switch to verify a fresh persisted request. It retries a receipt timeout once while the standby is still serving. The aggregate rollout receipt is written after public verification, which starts the observation clock.

Use the rollout receipt with [the capture command](scripts/capture_feedback_rerank.sh). It fixes a 10-minute request window starting with the next complete UTC minute after public verification. The earliest capture is 65 minutes after that request window ends. The audit reuses the original cohort and selects the new serving hash. It also counts logged rank-10 swaps so we can distinguish policy activation from how often a candidate actually qualified. Keep the weights and serving policy in place during the observation window and confirm that the returned coverage brackets the window before using the watch rates.

```bash
sudo bash scripts/deploy_feedback_rerank.sh "$serving_patch" "$release_commit" > "$HOME/m4-feedback-rollout.json"
# At or after capture_after_utc in the rollout receipt:
sudo bash scripts/capture_feedback_rerank.sh "$HOME/m4-feedback-rollout.json" > "$HOME/m4-feedback-post.json"
```

### Production results

Blue resumed with the rerank on December 5, 2026 at **21:48:11 UTC**. The first attempt had stopped while green served because the switch could not confirm a stored request within its timeout. The request later appeared in SQLite, and the resumed switch verified a fresh receipt through the gateway. The model hash `6f87dded4169` and verified training snapshot match the baseline. The serving identity changed from `46c014df95f7` to `2af3c26b6f5c`. [Verified rollout receipt](verification/m4-feedback-rollout-2026-12-05.json)

The post-deployment audit enrolled **7,273 eligible EASE responses from 7,259 users** between **21:49 and 21:59 UTC** and followed watches through **22:59 UTC**. The API sample and both Kafka partitions bracketed the required windows. The audit selected the new serving hash and exactly the same 53 titles. Of 7,434 retained API rows in the enrollment window, 130 used other serving methods and 31 failed or were incomplete. [Post-deployment aggregate](verification/m4-feedback-post-2026-12-05.json)

| Measure | Before | After | Change |
| --- | ---: | ---: | ---: |
| Popular-cohort share of top-10 positions | 83.94% (26,576 / 31,660) | 82.66% (60,116 / 72,730) | **−1.29 pp** |
| Popular-cohort share of later observed user/movie pairs | 55.08% (1,790 / 3,250) | 39.94% (288 / 721) | −15.13 pp |
| One-hour HitRate@20 | 56.35% (1,784 / 3,166) | 2.28% (166 / 7,273) | **−54.07 pp** |

The rerank promoted a title on **1,193 of 7,273 responses (16.40%)**. Each logged swap removed exactly one popular-cohort title from the top ten. Undoing those swaps on the same post-deployment slates gives 61,309 popular positions out of 72,730 (84.30%). The swap therefore reduced concentration by **1.64 percentage points on these same slates**, independent of the traffic mix in the earlier window.

The quality proxy fell sharply, and the sample cannot establish whether viewing quality improved or declined because of the policy. The two windows were nearly 14 hours apart. The later window had more sampled users but fewer retained subsequent watch pairs, about 0.10 per user compared with 1.03 earlier. Differences in viewing activity and watch retention can affect HitRate@20 even with complete timestamp bounds. The swap also preserves the set of titles, so a lower-scored title at rank 10 could affect what viewers notice, while the metric can register that tradeoff only through changed watch behavior. The measured gain is reduced concentration in served ranks. A ten-minute sample with frozen weights leaves effects on future training and the longer-term loop unresolved.
