from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import Enum
from typing import Any
from urllib.parse import urlsplit

from telethon.errors import (
    ChannelPrivateError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)
from telethon.tl.functions.messages import CheckChatInviteRequest
from telethon.tl.types import (
    Channel,
    ChannelForbidden,
    Chat,
    ChatForbidden,
    ChatInvite,
    ChatInviteAlready,
    ChatInvitePeek,
    User,
)

from link_database import (
    TELEGRAM_HOSTS,
    TELEGRAM_SERVICE_PATHS,
    normalize_telegram_link,
)


BROADCAST_CLASSIFICATION = "broadcast_channel"
DISCOVERED_ACCEPTED_CLASSIFICATIONS = frozenset(
    {BROADCAST_CLASSIFICATION, "supergroup", "basic_group"}
)
MANUAL_ATTEMPT_SOURCE_TYPES = frozenset(
    {"new_file", "manual", "scraped_file", "legacy_database"}
)
CONFIRMED_NON_CHANNEL_CLASSIFICATIONS = frozenset(
    {"bot", "user"}
)
CACHEABLE_CLASSIFICATIONS = frozenset(
    {
        BROADCAST_CLASSIFICATION,
        *CONFIRMED_NON_CHANNEL_CLASSIFICATIONS,
        "invalid",
    }
)

NetworkCall = Callable[
    [Callable[[], Awaitable[Any]], str],
    Awaitable[Any],
]
TransientPredicate = Callable[[BaseException], bool]


@dataclass(frozen=True)
class ChannelValidationResult:
    is_broadcast_channel: bool
    classification: str
    entity_type: str | None
    entity_id: int | None
    title: str | None
    normalized_link: str
    reason: str | None
    entity: Any = field(default=None, compare=False, repr=False)


CHANNEL_VALIDATION_CACHE: dict[str, ChannelValidationResult] = {}


class InputPolicy(str, Enum):
    MANUAL_OR_BATCH = "manual_or_batch"
    MESSAGE_DISCOVERY = "message_discovery"


def input_policy_for_source(source_type: str | None) -> InputPolicy:
    """Return the attempt policy for a durable job or direct CLI input."""
    if source_type == "message_discovery":
        return InputPolicy.MESSAGE_DISCOVERY
    return InputPolicy.MANUAL_OR_BATCH


def validation_allows_history_attempt(
    result: ChannelValidationResult,
    policy: InputPolicy,
) -> bool:
    """Decide whether an accessible resolved entity may be scanned."""
    if result.entity is None:
        return False
    if policy is InputPolicy.MESSAGE_DISCOVERY:
        return result.classification in DISCOVERED_ACCEPTED_CLASSIFICATIONS
    return True


def is_confirmed_non_channel(classification: str) -> bool:
    return classification in CONFIRMED_NON_CHANNEL_CLASSIFICATIONS


def _result(
    normalized_link: str,
    classification: str,
    *,
    entity_type: str | None = None,
    entity_id: int | None = None,
    title: str | None = None,
    reason: str | None = None,
    entity: Any = None,
) -> ChannelValidationResult:
    return ChannelValidationResult(
        is_broadcast_channel=classification == BROADCAST_CLASSIFICATION,
        classification=classification,
        entity_type=entity_type,
        entity_id=entity_id,
        title=title,
        normalized_link=normalized_link,
        reason=reason,
        entity=entity,
    )


def telegram_service_path(value: str) -> str | None:
    cleaned = value.strip().strip(".,;:!?)]}>\"'")
    if not cleaned:
        return None
    if "://" not in cleaned:
        cleaned = "https://" + cleaned
    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return None
    if (parsed.hostname or "").casefold() not in TELEGRAM_HOSTS:
        return None
    parts = [part for part in parsed.path.split("/") if part]
    if not parts:
        return None
    first = parts[0].casefold()
    return first if first in TELEGRAM_SERVICE_PATHS else None


def _entity_details(entity: Any) -> tuple[int | None, str | None]:
    entity_id_value = getattr(entity, "id", None)
    entity_id = (
        int(entity_id_value) if entity_id_value is not None else None
    )
    title_value = getattr(
        entity,
        "title",
        getattr(entity, "username", None),
    )
    title = str(title_value) if title_value else None
    return entity_id, title


def validate_resolved_entity(
    normalized_link: str,
    entity: Any,
) -> ChannelValidationResult:
    """Classify one resolved Telegram entity using Telegram metadata only."""
    normalized = normalize_telegram_link(normalized_link) or normalized_link
    entity_name = type(entity).__name__.casefold()
    entity_id, title = _entity_details(entity)

    if isinstance(entity, (Channel, ChannelForbidden)) or entity_name in {
        "channel",
        "channelforbidden",
    }:
        if bool(getattr(entity, "megagroup", False)):
            return _result(
                normalized,
                "supergroup",
                entity_type="channel",
                entity_id=entity_id,
                title=title,
                reason="Telegram identifies this target as a supergroup.",
                entity=entity,
            )
        if bool(getattr(entity, "broadcast", False)):
            return _result(
                normalized,
                BROADCAST_CLASSIFICATION,
                entity_type="channel",
                entity_id=entity_id,
                title=title,
                entity=entity,
            )
        return _result(
            normalized,
            "unresolved",
            entity_type="channel",
            entity_id=entity_id,
            title=title,
            reason="The Channel entity is not positively marked as broadcast.",
            entity=entity,
        )

    if isinstance(entity, (Chat, ChatForbidden)) or entity_name in {
        "chat",
        "chatforbidden",
    }:
        return _result(
            normalized,
            "basic_group",
            entity_type="chat",
            entity_id=entity_id,
            title=title,
            reason="Telegram identifies this target as a basic group.",
            entity=entity,
        )

    if isinstance(entity, User) or entity_name == "user":
        classification = "bot" if bool(getattr(entity, "bot", False)) else "user"
        return _result(
            normalized,
            classification,
            entity_type="user",
            entity_id=entity_id,
            title=title,
            reason=f"Telegram identifies this target as a {classification}.",
            entity=entity,
        )

    return _result(
        normalized,
        "unresolved",
        entity_type=type(entity).__name__.casefold() or None,
        entity_id=entity_id,
        title=title,
        reason="Telegram returned an unsupported or unknown entity type.",
        entity=entity,
    )


def _validate_invite_result(
    normalized_link: str,
    invite: Any,
) -> ChannelValidationResult:
    invite_name = type(invite).__name__.casefold()
    if isinstance(invite, (ChatInviteAlready, ChatInvitePeek)) or invite_name in {
        "chatinvitealready",
        "chatinvitepeek",
    }:
        return validate_resolved_entity(
            normalized_link,
            getattr(invite, "chat", None),
        )

    if isinstance(invite, ChatInvite) or invite_name == "chatinvite":
        title_value = getattr(invite, "title", None)
        title = str(title_value) if title_value else None
        if bool(getattr(invite, "megagroup", False)):
            return _result(
                normalized_link,
                "supergroup",
                entity_type="channel",
                title=title,
                reason="Telegram invite metadata identifies a supergroup.",
            )
        if bool(getattr(invite, "broadcast", False)):
            entity_id_value = getattr(invite, "id", None)
            return _result(
                normalized_link,
                BROADCAST_CLASSIFICATION,
                entity_type="channel",
                entity_id=(
                    int(entity_id_value)
                    if entity_id_value is not None
                    else None
                ),
                title=title,
                reason=(
                    "Broadcast channel confirmed by invite metadata; "
                    "the account does not yet expose an accessible entity."
                ),
            )
        if hasattr(invite, "channel") and not bool(
            getattr(invite, "channel")
        ):
            return _result(
                normalized_link,
                "basic_group",
                entity_type="chat",
                title=title,
                reason="Telegram invite metadata identifies a basic group.",
            )
        return _result(
            normalized_link,
            "unresolved",
            title=title,
            reason="Invite metadata does not safely identify the target type.",
        )

    chat = getattr(invite, "chat", None)
    if chat is not None:
        return validate_resolved_entity(normalized_link, chat)
    return _result(
        normalized_link,
        "unresolved",
        reason="Telegram returned unsupported invite metadata.",
    )


def _private_invite_hash(normalized_link: str) -> str | None:
    path = normalized_link.removeprefix("https://t.me/")
    if path.startswith("+"):
        return path[1:]
    if path.casefold().startswith("joinchat/"):
        return path.split("/", 1)[1]
    return None


# Public helpers used by the durable join coordinator. They intentionally
# return metadata only and never log or otherwise expose an invite hash.
private_invite_hash = _private_invite_hash
validate_invite_result = _validate_invite_result


async def _direct_network_call(
    operation: Callable[[], Awaitable[Any]],
    operation_name: str,
) -> Any:
    del operation_name
    return await operation()


async def validate_channel_target(
    client: Any,
    link: str,
    *,
    network_call: NetworkCall | None = None,
    is_transient_error: TransientPredicate | None = None,
    use_cache: bool = True,
) -> ChannelValidationResult:
    """Resolve and positively validate one Telegram broadcast channel."""
    normalized = normalize_telegram_link(link)
    if normalized is None:
        classification = (
            "service_link" if telegram_service_path(link) is not None else "invalid"
        )
        return _result(
            "",
            classification,
            reason="The value is not a supported Telegram channel link.",
        )

    if use_cache:
        cached = CHANNEL_VALIDATION_CACHE.get(normalized)
        if cached is not None:
            return cached

    call = network_call or _direct_network_call
    invite_hash = _private_invite_hash(normalized)
    try:
        if invite_hash is not None:
            invite = await call(
                lambda: client(CheckChatInviteRequest(invite_hash)),
                "Telegram invite inspection",
            )
            result = _validate_invite_result(normalized, invite)
        else:
            entity = await call(
                lambda: client.get_entity(normalized),
                "Telegram channel validation",
            )
            result = validate_resolved_entity(normalized, entity)
    except (
        InviteHashExpiredError,
        InviteHashInvalidError,
        UsernameInvalidError,
        UsernameNotOccupiedError,
        ValueError,
    ) as error:
        result = _result(
            normalized,
            "invalid",
            reason=f"Telegram rejected the target: {type(error).__name__}.",
        )
    except ChannelPrivateError as error:
        result = _result(
            normalized,
            "inaccessible",
            reason=f"Telegram access failed: {type(error).__name__}.",
        )
    except Exception as error:
        if is_transient_error is not None and is_transient_error(error):
            raise
        result = _result(
            normalized,
            "unresolved",
            reason=f"Telegram target validation failed: {type(error).__name__}.",
        )

    if use_cache and result.classification in CACHEABLE_CLASSIFICATIONS:
        CHANNEL_VALIDATION_CACHE[normalized] = result
    return result
