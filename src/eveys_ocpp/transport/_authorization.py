"""WS-edge device-authorization check.

Runs after the Basic Auth gate. Two branches:

- The `cp_id` is authorized — `charge_points.authorized_at IS NOT
  NULL`. Accept the upgrade, connection runs normally, **IP rate
  limit is bypassed** so a legitimate NAT'd fleet reconnecting rapidly
  never trips the ban. Deliberately NOT "row exists in charge_points"
  — a legacy stub from before migration 0018 exists but has
  `authorized_at IS NULL` and gets the pending treatment, same as a
  brand-new device.
- Anything else (no row OR row exists with authorized_at IS NULL) →
  apply the IP rate limit first (unknown devices are the only surface
  where a scanner or abuser can burn our budget). If the IP is
  allowed and `auto_authorize_backend_devices` is on, ask the backend:
  a device it already accepts is authorized here without an operator.
  Otherwise add the device to the Redis pending list
  (`cp:pending:{cp_id}`) with the pending TTL and accept the upgrade
  **flagged as pending** — the handler layer reads that flag and
  returns CALLERROR for every inbound OCPP call except BootNotification
  (which is Accepted but cached in Redis, not written to Postgres)
  until an operator posts `/authorizations/{cp_id}/authorize`.

The pending row's TTL is what removes stale entries — no sweeper
needed. On operator authorize, the row is moved from Redis into
`charge_points` AND `authorized_at` is stamped; from that point the
device follows the authorized branch on every subsequent upgrade.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from eveys_ocpp.metrics import registry as metrics_registry
from eveys_ocpp.observability import get_logger
from eveys_ocpp.persistence.db import session_scope
from eveys_ocpp.persistence.repositories import (
    is_authorized_cp_id,
    mark_charge_point_authorized,
    upsert_charge_point_boot,
)

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

    from eveys_ocpp.pending_authorizations import PendingAuthorizations
    from eveys_ocpp.platform import BackendHTTPClient
    from eveys_ocpp.transport._ip_rate_limiter import IpRateLimiter

log = get_logger(__name__)


# Closed enum of outcomes — bounded label set on the metric counter.
OUTCOME_AUTHORIZED = "authorized"
OUTCOME_BACKEND_AUTHORIZED = "backend_authorized"
OUTCOME_PENDING_NEW = "pending_new"
OUTCOME_PENDING_REFRESHED = "pending_refreshed"
OUTCOME_IP_BLOCKED = "ip_blocked"
OUTCOME_DB_ERROR = "db_error"
OUTCOME_REDIS_ERROR = "redis_error"


@dataclass(frozen=True, slots=True)
class AuthorizationCheck:
    """Result of `check_and_record_authorization`.

    - `accepted=True, is_pending=False` → authorized fleet member;
      connection runs normally.
    - `accepted=True, is_pending=True`  → unknown device on the
      operator's pending queue; upgrade accepted so the operator can
      see it in the UI, but handlers gate every DB write on this flag.
    - `accepted=False`                  → reject the WS upgrade (401 or
      429, depending on `outcome`).
    """

    accepted: bool
    is_pending: bool
    outcome: str


async def check_and_record_authorization(
    *,
    cp_id: str,
    peer_ip: str | None,
    user_agent: str | None,
    session_factory: async_sessionmaker[AsyncSession],
    pending_store: PendingAuthorizations,
    ip_rate_limiter: IpRateLimiter | None,
    now: datetime,
    backend_client: BackendHTTPClient | None = None,
) -> AuthorizationCheck:
    """Decide whether `cp_id` may connect.

    One indexed Postgres round-trip on the authorized path; one Redis
    EXISTS + one Redis SET on the pending path; plus one Redis
    INCR/EXISTS on the IP rate-limit hop. All well within the
    upgrade's latency budget. With `backend_client` set, an unknown
    device also costs one backend register call.

    Fails closed on Postgres error (the authorized decision needs the
    DB to be truthful). Fails closed on Redis error only for the
    pending write — an IP rate-limit Redis error is fail-open (see
    `IpRateLimiter.check`)."""
    try:
        async with session_factory() as session:
            authorized = await is_authorized_cp_id(session, cp_id=cp_id)
    except Exception as exc:
        log.warning(
            "authorization.db_error",
            cp_id=cp_id,
            error_type=type(exc).__name__,
            error=str(exc),
        )
        return AuthorizationCheck(accepted=False, is_pending=False, outcome=OUTCOME_DB_ERROR)

    if authorized:
        # Authorized fleet member (`charge_points.authorized_at` set).
        # Bypass IP rate limit per the fleet design — legitimate
        # reconnects, however aggressive, are not abuse.
        return AuthorizationCheck(accepted=True, is_pending=False, outcome=OUTCOME_AUTHORIZED)

    # Unknown cp_id. Apply the IP rate limit before touching Redis so a
    # banned IP can't keep refreshing pending TTLs.
    if ip_rate_limiter is not None:
        decision = await ip_rate_limiter.check(peer_ip)
        metrics_registry.WS_IP_RATE_LIMIT_TOTAL.labels(outcome=decision.outcome).inc()
        if not decision.allowed:
            log.info(
                "ws.ip_rate_limit_denied",
                cp_id=cp_id,
                peer_ip=peer_ip,
                outcome=decision.outcome,
            )
            return AuthorizationCheck(accepted=False, is_pending=False, outcome=OUTCOME_IP_BLOCKED)

    if backend_client is not None and await _authorize_from_backend(
        cp_id=cp_id,
        session_factory=session_factory,
        pending_store=pending_store,
        backend_client=backend_client,
        now=now,
    ):
        return AuthorizationCheck(
            accepted=True, is_pending=False, outcome=OUTCOME_BACKEND_AUTHORIZED
        )

    # Add to Redis pending. Upsert returns the row so we can classify
    # `pending_new` vs `pending_refreshed` off the attempt counter,
    # which is what the operator sees in the pending queue.
    try:
        row = await pending_store.upsert(
            cp_id=cp_id,
            peer_ip=peer_ip,
            user_agent=user_agent,
            now=now,
        )
    except Exception as exc:
        log.warning(
            "authorization.redis_error",
            cp_id=cp_id,
            error_type=type(exc).__name__,
            error=str(exc),
        )
        return AuthorizationCheck(accepted=False, is_pending=False, outcome=OUTCOME_REDIS_ERROR)

    outcome = OUTCOME_PENDING_NEW if int(row.get("attempts", 1)) == 1 else OUTCOME_PENDING_REFRESHED
    return AuthorizationCheck(accepted=True, is_pending=True, outcome=outcome)


async def _authorize_from_backend(
    *,
    cp_id: str,
    session_factory: async_sessionmaker[AsyncSession],
    pending_store: PendingAuthorizations,
    backend_client: BackendHTTPClient,
    now: datetime,
) -> bool:
    """Authorize `cp_id` when the backend already accepts it.

    Any other answer, and any error, leaves the device on the operator's
    pending queue; the next reconnect asks again."""
    try:
        row = await pending_store.get(cp_id) or {}
        result = await backend_client.register_charge_point(
            cp_id=cp_id,
            vendor=row.get("vendor"),
            model=row.get("model"),
            firmware_version=row.get("firmware"),
            serial_number=row.get("serial_number"),
            boot_at=now.isoformat(),
        )
        if result.registration_status != "Accepted":
            return False
        async with session_scope(session_factory) as session:
            await upsert_charge_point_boot(
                session,
                cp_id=cp_id,
                vendor=row.get("vendor"),
                model=row.get("model"),
                firmware_version=row.get("firmware"),
                serial_number=row.get("serial_number"),
                boot_at=now,
            )
            await mark_charge_point_authorized(session, cp_id=cp_id, at=now)
    except Exception as exc:
        log.warning(
            "authorization.backend_check_failed",
            cp_id=cp_id,
            error_type=type(exc).__name__,
            error=str(exc),
        )
        return False
    log.info("authorization.backend_authorized", cp_id=cp_id)
    # The device is authorized from here on; a leftover pending row only
    # lingers in the operator's queue until its TTL.
    try:
        await pending_store.remove(cp_id)
    except Exception as exc:
        log.warning("authorization.pending_remove_failed", cp_id=cp_id, error=str(exc))
    return True
