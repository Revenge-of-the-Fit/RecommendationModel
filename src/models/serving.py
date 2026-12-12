"""Pydantic schemas for data passed between the API and serving service."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, PositiveInt, field_validator


class Recommendation(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False)

    movie_id: str = Field(min_length=1, pattern=r"^[^,\s]+$")
    title: str
    score: float
    reason: str | None = None


class RecommendationResult(BaseModel):
    user_id: PositiveInt
    method: Literal["ease", "llm_cold_start", "popularity"]
    recommendations: list[Recommendation] = Field(min_length=1, max_length=20)
    fallback_reason: str | None = None
    personalization_eligibility: Literal["eligible", "ineligible", "unknown"] = "unknown"
    content_filter: dict | None = None
    feedback_promoted_from_rank: Annotated[int, Field(ge=11, le=20)] | None = None
    cached: bool | None = None
    preparation_attempted: bool | None = None
    preparation_wait_ms: float | None = None
    preparation_admission: Literal[
        "admitted", "shared", "cooldown", "deferred_budget", "deferred_queue",
        "deferred_storage", "unavailable",
    ] | None = None
    llm_model: str | None = None
    profile_version: str | None = None
    profile_id: str | None = None
    llm_attempt_id: str | None = None
    llm_response_id: str | None = None
    prompt_version: str | None = None
    schema_version: str | None = None
    profile_origin: Literal["llm", "legacy_cache"] | None = None

    @field_validator("recommendations")
    @classmethod
    def unique_movie_ids(cls, recommendations: list[Recommendation]) -> list[Recommendation]:
        movie_ids = [item.movie_id for item in recommendations]
        if len(movie_ids) != len(set(movie_ids)):
            raise ValueError("Recommendation IDs must be unique")
        return recommendations
