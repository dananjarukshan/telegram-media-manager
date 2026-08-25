from __future__ import annotations

import asyncio
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from channel_jobs import (
    bind_job_entity,
    cleanup_discovered_non_channel_job,
    exclude_non_channel_job,
    mark_job_validated_broadcast,
    record_job_validation_result,
    record_unclaimed_validation_inaccessible,
)
from channel_validator import (
    BROADCAST_CLASSIFICATION,
    DISCOVERED_ACCEPTED_CLASSIFICATIONS,
    ChannelValidationResult,
    InputPolicy,
    NetworkCall,
    TransientPredicate,
    input_policy_for_source,
    is_confirmed_non_channel,
    validate_channel_target,
    validation_allows_history_attempt,
)


@dataclass
class ValidationRunStatistics:
    examined: int = 0
    already_validated_broadcasts: int = 0
    already_resolved_manual_targets: int = 0
    broadcast_channels: int = 0
    manual_targets_allowed: int = 0
    excluded_non_channels: int = 0
    deleted_untouched_discoveries: int = 0
    preserved_historical_exclusions: int = 0
    unresolved_or_inaccessible: int = 0
    entity_duplicates: int = 0
    already_excluded: int = 0
    manual_targets_unchanged: int = 0


def stored_job_classification(job: dict[str, Any]) -> str | None:
    classification = (
        job.get("target_classification")
        or job.get("discovery_classification")
    )
    if classification:
        return str(classification)
    entity_type = str(job.get("entity_type") or "").casefold()
    if entity_type == "chat":
        return "basic_group"
    if entity_type == "user":
        return "user"
    return None


async def _store_broadcast_result(
    job_id: int,
    result: ChannelValidationResult,
) -> bool:
    if result.entity_id is None:
        await asyncio.to_thread(
            mark_job_validated_broadcast,
            job_id,
            entity_type=result.entity_type or "channel",
            entity_id=None,
            channel_title=result.title,
            reason=result.reason,
        )
        return False
    binding = await asyncio.to_thread(
        bind_job_entity,
        job_id,
        result.entity_type or "channel",
        result.entity_id,
        channel_title=result.title,
    )
    return binding.merged


async def _store_manual_result(
    job_id: int,
    result: ChannelValidationResult,
) -> bool:
    if result.entity_id is None or result.entity_type is None:
        await asyncio.to_thread(
            record_job_validation_result,
            job_id,
            result.classification,
            result.reason,
        )
        return False
    binding = await asyncio.to_thread(
        bind_job_entity,
        job_id,
        result.entity_type,
        result.entity_id,
        classification=result.classification,
        channel_title=result.title,
        validation_reason=result.reason,
    )
    return binding.merged


async def validate_job_rows(
    client: Any,
    jobs: Iterable[dict[str, Any]],
    *,
    network_call: NetworkCall,
    is_transient_error: TransientPredicate,
    cleanup_discoveries: bool = False,
    allow_all_sources: bool = False,
    account_name: str | None = None,
) -> ValidationRunStatistics:
    """Validate queued jobs without holding SQLite across Telegram calls."""
    statistics = ValidationRunStatistics()
    for job in jobs:
        statistics.examined += 1
        job_id = int(job["id"])
        status = str(job["status"])
        stored = stored_job_classification(job)
        policy = input_policy_for_source(str(job.get("source_type") or ""))

        if cleanup_discoveries and policy is InputPolicy.MANUAL_OR_BATCH:
            statistics.manual_targets_unchanged += 1
            continue

        if status == "excluded_non_channel":
            statistics.already_excluded += 1
            continue
        if (
            stored == BROADCAST_CLASSIFICATION
            and job.get("entity_type") == "channel"
            and job.get("entity_id") is not None
        ):
            statistics.already_validated_broadcasts += 1
            continue
        if (
            policy is InputPolicy.MANUAL_OR_BATCH
            and stored is not None
            and job.get("entity_type") is not None
            and job.get("entity_id") is not None
        ):
            statistics.already_resolved_manual_targets += 1
            continue

        result: ChannelValidationResult
        if (
            policy is InputPolicy.MESSAGE_DISCOVERY
            and stored is not None
            and is_confirmed_non_channel(stored)
        ):
            result = ChannelValidationResult(
                False,
                stored,
                str(job.get("entity_type") or "") or None,
                (
                    int(job["entity_id"])
                    if job.get("entity_id") is not None
                    else None
                ),
                str(job.get("channel_title") or "") or None,
                str(job["normalized_link"]),
                str(job.get("validation_reason") or "") or None,
            )
        else:
            result = await validate_channel_target(
                client,
                str(job["normalized_link"]),
                network_call=network_call,
                is_transient_error=is_transient_error,
            )

        if (
            policy is InputPolicy.MANUAL_OR_BATCH
            and validation_allows_history_attempt(result, policy)
        ):
            merged = await _store_manual_result(job_id, result)
            statistics.manual_targets_allowed += 1
            statistics.broadcast_channels += int(result.is_broadcast_channel)
            statistics.entity_duplicates += int(merged)
            continue

        if result.classification in DISCOVERED_ACCEPTED_CLASSIFICATIONS:
            merged = (
                await _store_broadcast_result(job_id, result)
                if result.is_broadcast_channel
                else await _store_manual_result(job_id, result)
            )
            statistics.broadcast_channels += int(result.is_broadcast_channel)
            statistics.entity_duplicates += int(merged)
            continue

        if (
            policy is InputPolicy.MESSAGE_DISCOVERY
            and is_confirmed_non_channel(result.classification)
        ):
            if cleanup_discoveries:
                cleanup = await asyncio.to_thread(
                    cleanup_discovered_non_channel_job,
                    job_id,
                    result.classification,
                    reason=result.reason,
                    allow_all_sources=allow_all_sources,
                )
                if cleanup.action == "deleted":
                    statistics.deleted_untouched_discoveries += 1
                elif cleanup.action == "excluded":
                    statistics.preserved_historical_exclusions += 1
                elif cleanup.action == "already_excluded":
                    statistics.already_excluded += 1
            else:
                changed = await asyncio.to_thread(
                    exclude_non_channel_job,
                    job_id,
                    result.classification,
                    reason=result.reason,
                )
                statistics.excluded_non_channels += int(changed)
            continue

        await asyncio.to_thread(
            record_job_validation_result,
            job_id,
            result.classification,
            result.reason,
        )
        if account_name is not None:
            await asyncio.to_thread(
                record_unclaimed_validation_inaccessible,
                job_id,
                account_name,
                result.reason,
            )
        statistics.unresolved_or_inaccessible += 1
    return statistics
