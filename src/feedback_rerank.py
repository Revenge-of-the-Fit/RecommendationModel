"""Give one lower-popularity, similarly scored title a more visible slot."""

import json
from pathlib import Path

from storage.profiles import content_version


BASELINE = Path(__file__).resolve().parents[1] / "verification" / "m4-feedback-baseline-2026-12-05.json"
TARGET_RANK = 10
LAST_RANK = 20
RELATIVE_SCORE_MARGIN = 0.10


class FeedbackRerank:
    def __init__(self, cohort):
        titles = cohort["movie_ids"]
        if (not isinstance(titles, list) or not titles or not all(isinstance(title, str) and title for title in titles)
                or len(set(titles)) != len(titles)):
            raise ValueError("The feedback baseline must contain distinct popular movie IDs")
        self.popular = frozenset(titles)
        self.configuration = {
            "id": "popularity-feedback-v1",
            "cohort_source_model": cohort["source_model"],
            "cohort_version": content_version(sorted(self.popular)),
            "cohort_title_count": len(self.popular),
            "target_rank": TARGET_RANK,
            "last_candidate_rank": LAST_RANK,
            "relative_score_margin": RELATIVE_SCORE_MARGIN,
        }

    @classmethod
    def load(cls):
        return cls(json.loads(BASELINE.read_bytes())["cohort"])

    def promote(self, scored_slate, scored_count):
        """Swap with the first qualifying candidate and return its original rank."""
        if scored_count <= TARGET_RANK:
            return None
        target = TARGET_RANK - 1
        displaced = scored_slate[target]
        if displaced["movie_id"] not in self.popular:
            return None
        score = displaced["score"]
        minimum = score - RELATIVE_SCORE_MARGIN * abs(score)
        for index in range(TARGET_RANK, min(scored_count, LAST_RANK)):
            candidate = scored_slate[index]
            if candidate["movie_id"] not in self.popular and candidate["score"] >= minimum:
                scored_slate[target], scored_slate[index] = candidate, displaced
                return index + 1
        return None
