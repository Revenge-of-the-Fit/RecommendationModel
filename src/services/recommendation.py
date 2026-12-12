"""Reuse the existing recommendation entry point with persistent resources."""

import logging
import os
import sqlite3
import time
from pathlib import Path

from cold_start import ColdStartRecommender
from content_ratings import BLOCKLIST, ContentPolicy, SNAPSHOT
from dataset import MovieDataset
from feedback_rerank import FeedbackRerank
from models.serving import RecommendationResult
from models.settings import ServingSettings
from preferences import ColdStartError
from provenance import register_serving
from recommend import rank_for_user, seen_by_model
from recommender import EaseRecommender
from services.versions import code_version, dataset_version, file_version
from storage.live import LiveStore, merge_history, read_live_user
from storage.profiles import content_version


LOGGER = logging.getLogger(__name__)


class RecommendationService:
    def __init__(
        self,
        model: EaseRecommender,
        dataset: MovieDataset,
        cold_start: ColdStartRecommender,
        versions: dict[str, str] | None = None,
    ):
        self.model = model
        self.dataset = dataset
        self.content_policy = ContentPolicy(dataset.movies, dataset.users)
        self.ratings_version = file_version(SNAPSHOT)
        self.blocklist_version = file_version(BLOCKLIST)
        self.feedback_rerank = FeedbackRerank.load()
        self.cold_start = cold_start
        self.versions = versions or {}
        self.profile_import_error = None
        self.provenance_error = None
        self.settings = None
        self.live_worker = None

    @classmethod
    def load(cls, settings: ServingSettings) -> "RecommendationService":
        original = settings.model_path.stat()
        model = EaseRecommender.load(settings.model_path)
        artifact_version = file_version(settings.model_path)
        current = settings.model_path.stat()
        if (original.st_dev, original.st_ino, original.st_size, original.st_mtime_ns) != (
            current.st_dev, current.st_ino, current.st_size, current.st_mtime_ns,
        ):
            raise ValueError("Model artifact changed while loading; retry startup")
        dataset = MovieDataset(settings.data_directory)
        if not set(model.movie_ids).issubset(set(dataset.movies["movie_id"])):
            raise ValueError("The trained model contains movies absent from the catalog")
        if settings.licensing_penalty:
            model.configure_licensing_penalty(settings.licensing_fees_path, settings.licensing_penalty)
            LOGGER.info("Loaded licensing ranking policy: %s", model.licensing_policy)
        cold_start = ColdStartRecommender(
            dataset.movies, settings.cache_directory, model=model, storage_path=settings.storage_path
        )
        profile_import_error = None
        try:
            cold_start.interpreter.import_cache_profiles()
        except Exception as error:
            profile_import_error = type(error).__name__
            LOGGER.error("Profile provenance import unavailable (%s)", profile_import_error)
        service = cls(model, dataset, cold_start, versions={
            "model": artifact_version,
            "dataset": dataset_version(settings.data_directory),
        })
        service.profile_import_error = profile_import_error
        service.settings = settings
        if settings.provenance_directory is not None:
            try:
                served, training = register_serving(
                    settings.provenance_directory, model_version=service.versions["model"],
                    catalog_version=service.versions["dataset"], ranking=service.ranking_configuration(),
                    source_version=code_version(Path(__file__).resolve().parents[1]),
                    source_revision=os.environ.get("APP_REVISION", "unknown"),
                    model_path=settings.model_path, model=model,
                )
                service.versions.update(serving=served)
                if training:
                    service.versions.update(training_dataset=training)
            except (OSError, ValueError, KeyError, TypeError) as error:
                # Leave serving available; do not advertise a receipt we could not write.
                service.provenance_error = type(error).__name__
                LOGGER.error("Serving provenance unavailable (%s)", type(error).__name__)
        if settings.live_enabled:
            from services.live_worker import LiveProfileWorker
            with LiveStore(settings.storage_path):
                pass
            service.live_worker = LiveProfileWorker(settings, cold_start)
        return service

    def ranking_configuration(self) -> dict:
        """Include any ranking policy parameters used by this service in its identity."""
        return {
            "policy": "ease-with-profile-and-popularity-fallback",
            "top_k": 20,
            "content_policy": {"id": "us-age-v1", "ratings_version": self.ratings_version, "blocklist_version": self.blocklist_version,
                               "under_13_or_unknown": ["G", "PG"], "teen_additional": ["PG-13"]},
            "feedback_rerank": self.feedback_rerank.configuration,
            **({"licensing": self.model.licensing_policy} if self.model.licensing_policy else {}),
            **self.settings.model_dump(include={
                "live_enabled", "live_source_id", "live_topic", "cold_start_wait_seconds",
                "recommendation_budget_seconds",
                "public_preparation_limit", "public_preparation_window_seconds",
            }),
        }

    def start(self):
        if self.live_worker is not None:
            self.live_worker.start()

    def close(self):
        if self.live_worker is not None:
            return self.live_worker.close()
        return True

    def recommend(self, user_id: int, *, deadline=None) -> RecommendationResult:
        started = time.monotonic()
        budget = self.settings.recommendation_budget_seconds if self.settings is not None else 0.5
        deadline = min(deadline if deadline is not None else started + budget, started + budget)
        seen = seen_by_model(self.model, user_id)
        fallback = {"user_id": user_id, "method": "popularity", "fallback_reason": "deadline",
                    "recommendations": []}
        if deadline - time.monotonic() <= 0.07:
            result = fallback
        else:
            result = self._rank(user_id, started, deadline, seen)
            if time.monotonic() >= deadline:
                result = {**fallback, "personalization_eligibility": result.get(
                    "personalization_eligibility", "unknown"
                ), **{field: result[field] for field in (
                    "preparation_attempted", "preparation_wait_ms", "preparation_admission",
                ) if field in result}}
        # Resolve age after preparation: a first request may just have fetched a newer age.
        band = self.content_policy.serving_band(user_id, self.settings.storage_path) if self.settings else "unknown"
        served = self.content_policy.finish(result, band, 20, seen)
        if served["method"] == "ease":
            slate = served["recommendations"]
            scored_count = len(slate) - served["content_filter"]["backfilled"]
            served["feedback_promoted_from_rank"] = self.feedback_rerank.promote(slate, scored_count)
        return RecommendationResult.model_validate(served)

    def _rank(self, user_id, started, deadline, seen):
        if self.settings is not None and self.settings.live_enabled:
            try:
                history = read_live_user(self.settings.storage_path, user_id,
                                         self.settings.live_source_id, self.settings.live_topic)
            except (sqlite3.Error, OSError, ValueError) as error:
                LOGGER.error("Live state unavailable (%s)", type(error).__name__)
            else:
                seen.update(history["seen"])
                supported, _ = merge_history(self.model, user_id, history)
                prepared = history["prepared"]
                if (not supported and prepared is None and self.live_worker is not None):
                    fallback = self._recommend_live(user_id, history, seen)
                    if fallback["method"] == "llm_cold_start":
                        return fallback
                    wait = max(0, min(
                        started + self.settings.cold_start_wait_seconds,
                        deadline - 0.05,
                    ) - time.monotonic())
                    waiting = time.monotonic()
                    preparation = self.live_worker.prepare(user_id, wait)
                    waited_ms = (time.monotonic() - waiting) * 1000
                    if preparation.completed and time.monotonic() < deadline - 0.01:
                        try:
                            history = read_live_user(self.settings.storage_path, user_id,
                                                     self.settings.live_source_id, self.settings.live_topic)
                        except (sqlite3.Error, OSError, ValueError):
                            pass
                    result = self._recommend_live(user_id, history, seen) if preparation.completed else fallback
                    return {**result,
                        "preparation_attempted": wait > 0,
                        "preparation_wait_ms": waited_ms,
                        "preparation_admission": preparation.admission,
                    }
                return self._recommend_live(user_id, history, seen)
        try:
            result = rank_for_user(
                self.model,
                user_id,
                top_k=20,
                offline=True,
                dataset=self.dataset,
                cold_start=self.cold_start,
            )
        except ColdStartError:
            # A missing/invalid cached profile uses the existing popularity fallback.
            result = {
                "user_id": user_id,
                "method": "popularity",
                "fallback_reason": "cold_start_profile_unavailable",
                "recommendations": self.model.recommend(user_id, 20).to_dict(orient="records"),
            }
        # The offline path can establish eligibility from the saved model or a usable cached profile.
        if self.model.has_positive_history(user_id) or result.get("profile_version"):
            result["personalization_eligibility"] = "eligible"
        elif self.settings is None or not self.settings.live_enabled:
            result["personalization_eligibility"] = "ineligible"
        return result

    def _recommend_live(self, user_id, history, excluded):
        supported, seen = merge_history(self.model, user_id, history)
        prepared = history["prepared"]
        saved = prepared.get("profile") if prepared else None
        if saved:
            profile = saved["profile"]
            excluded_genres = set(profile["excluded_genres"])
            seen.update(movie for movie, genres in zip(self.cold_start.movie_ids, self.cold_start.movie_genres)
                        if genres & excluded_genres)
            seen.update(self.cold_start.movie_ids[index] for index in
                        self.cold_start._match_titles(profile["liked_titles"] + profile["disliked_titles"]))
        excluded.update(seen)
        if supported:
            result = {"user_id": user_id, "method": "ease", "personalization_eligibility": "eligible",
                      "recommendations": self.model.recommend_from_profile(supported, seen, 20).to_dict(orient="records")}
            if saved:
                reference = saved.get("_provenance") or {}
                result.update(
                    profile_version=content_version(saved["profile"]), profile_id=reference.get("profile_id"),
                    llm_attempt_id=reference.get("attempt_id"), llm_response_id=saved.get("response_id"),
                    llm_model=saved.get("model"), profile_origin=reference.get("origin"),
                    prompt_version=reference.get("prompt_version"), schema_version=reference.get("schema_version"),
                )
        elif saved:
            result = {"user_id": user_id, "method": "llm_cold_start", "personalization_eligibility": "eligible",
                      **self.cold_start.recommend_profile(saved, 20, seen)}
        elif prepared is None:
            try:
                users = self.dataset.users.loc[self.dataset.users["user_id"].eq(user_id)]
                user = users.iloc[0] if not users.empty else None
                if user is not None and (user.self_description_likes.strip() or user.self_description_dislikes.strip()):
                    result = {"user_id": user_id, "method": "llm_cold_start",
                              "personalization_eligibility": "eligible", **self.cold_start.recommend(user.self_description_likes, user.self_description_dislikes,
                                                          20, seen, offline=True)}
                else:
                    result = self._live_fallback(user_id, seen, "live_profile_pending")
            except ColdStartError:
                result = self._live_fallback(user_id, seen, "live_profile_pending")
        else:
            result = self._live_fallback(user_id, seen, "no_description_or_positive_history")
        return result

    def _live_fallback(self, user_id, seen, reason):
        return {"user_id": user_id, "method": "popularity", "fallback_reason": reason,
                "personalization_eligibility": "ineligible",
                "recommendations": self.model.recommend_from_profile(set(), seen, 20, popularity_only=True).to_dict(orient="records")}
