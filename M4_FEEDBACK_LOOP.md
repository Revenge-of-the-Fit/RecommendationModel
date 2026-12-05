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

For [issue 59](https://github.com/Revenge-of-the-Fit/RecommendationModel/issues/59), the proposed intervention is one eligible promotion from ranks 11–20 into rank 10 on EASE slates, within a score margin chosen before rollout. It changes a high-ranked position while keeping the consideration set small. The service's content-safety rules still apply to the final slate. The tradeoff is that a different title at rank 10 may be less useful to that viewer.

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

The capture runs from the active API container with `PYTHONPATH=/app/src` and defaults to that slot's live serving version and model artifact. Run the script with `--end` set to the recorded UTC endpoint to revisit the same time window while the rows remain available. Retention and watch coalescing can change which observations are recoverable. Preserve the original aggregate JSON for the report and leave the request and watch records on the VM.
