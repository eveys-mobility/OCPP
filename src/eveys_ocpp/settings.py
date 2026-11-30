"""Environment-driven configuration for eveys/ocpp.

All runtime configuration goes through this module. Direct `os.environ`
reads elsewhere are forbidden (see `03-coding-standards.md`).

Every field carries metadata required by ADR-0025: `description=` plus
`json_schema_extra={category, impact, secret, stability}`. The doc at
`docs/11-configuration-reference.md` and `.env.example` are generated
from this model by `scripts/render_config_reference.py`.
"""

from __future__ import annotations

import socket
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Top-level settings, populated from environment variables.

    All vars are prefixed `EVEYS_OCPP_` to avoid collisions with sibling
    services in the same monorepo.
    """

    model_config = SettingsConfigDict(
        env_prefix="EVEYS_OCPP_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
    )

    # ---- WS server ------------------------------------------------------
    ws_host: str = Field(
        default="0.0.0.0",
        description="Bind address for the OCPP WebSocket server.",
        json_schema_extra={
            "category": "ws_server",
            "impact": (
                "Restricting from `0.0.0.0` (all interfaces) to a specific "
                "NIC limits which network reaches chargers."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    ws_port: int = Field(
        default=9000,
        ge=1,
        le=65535,
        description="Port the WS server listens on.",
        json_schema_extra={
            "category": "ws_server",
            "impact": (
                "Must match the docker-compose container port mapping and the "
                "charger's CSMS URL. Container exposes 9000 internally; host "
                "port may be remapped (e.g. 19000)."
            ),
            "secret": False,
            "stability": "structural",
        },
    )

    # ---- WS server keepalive (server-side RFC 6455 ping/pong) -----------
    #
    # NOT to be confused with `ocpp_cfg_websocket_ping_interval_seconds`
    # (category `ocpp_defaults`, further down this file). That one is the
    # OCPP configuration key `WebSocketPingInterval` we PUSH TO the
    # charger after boot — it governs how often the *charger* pings *us*.
    # The three fields below are handed to
    # `websockets.asyncio.server.serve()` in `transport/ws_server.py` and
    # govern how often *we* ping the *charger* and how long we wait for
    # its pong before killing the socket.
    #
    # The library defaults (20 s interval / 20 s timeout) are far too
    # aggressive for chargers on high-latency cellular links: the pong
    # for the t=20 s ping arrived after the t=40 s deadline, so healthy
    # sessions were closed with "keepalive ping timeout" at exactly
    # 40.01 s / 60.01 s. In production that put five chargers into a
    # permanent reconnect loop (~185 reconnects/hour, each dragging a
    # 9-key post-boot ChangeConfiguration push behind it) and left them
    # offline roughly 40 % of the time.
    ws_keepalive_ping_interval_seconds: int = Field(
        default=30,
        ge=0,
        le=3600,
        description=(
            "How often the *gateway* sends a WebSocket ping frame to each "
            "connected charger (`websockets` `ping_interval`). `0` disables "
            "server-initiated keepalive entirely, leaving liveness detection "
            "to TCP and to the charger's own pings. Distinct from "
            "`ocpp_cfg_websocket_ping_interval_seconds`, which is the OCPP "
            "`WebSocketPingInterval` key pushed TO the charger."
        ),
        json_schema_extra={
            "category": "ws_server",
            "impact": (
                "Read once when the listener is created; restart the gateway "
                "to apply. The library default (20 s) paired with a 20 s pong "
                "deadline killed chargers on high-latency cellular at exactly "
                "40 s. 30 s keeps NAT / load-balancer idle timers warm without "
                "flooding constrained links."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ws_keepalive_ping_timeout_seconds: int = Field(
        default=30,
        ge=0,
        le=3600,
        description=(
            "How long the gateway waits for a charger's pong before closing "
            "the connection with `keepalive ping timeout` (`websockets` "
            "`ping_timeout`). `0` disables the deadline: pings are still "
            "sent, but a missing pong never closes the socket."
        ),
        json_schema_extra={
            "category": "ws_server",
            "impact": (
                "In practice this is how fast a socket the charger has already "
                "abandoned gets reaped: worst-case detection is roughly "
                "`ping_interval + ping_timeout`. Chargers that drop TCP without "
                "a close frame reconnect on a fresh socket immediately (see the "
                "`connections.replaced` log line), so a long timeout mostly "
                "means more orphaned sockets held at once, not more resilience. "
                "Raise it only if healthy chargers on slow links are being "
                "closed mid-session."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ws_keepalive_close_timeout_seconds: int = Field(
        default=10,
        ge=1,
        le=300,
        description=(
            "How long the gateway waits for the WebSocket closing handshake "
            "to complete before dropping the TCP connection (`websockets` "
            "`close_timeout`)."
        ),
        json_schema_extra={
            "category": "ws_server",
            "impact": (
                "Only affects how long a dying connection lingers in "
                "`ws_connections_active`. Raising it holds sockets and the "
                "per-connection task longer on a lossy link; lowering it "
                "reclaims them faster at the cost of a less graceful close."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- gRPC server ----------------------------------------------------
    grpc_host: str = Field(
        default="0.0.0.0",
        description=(
            "Bind address for the inbound gRPC server (sibling services "
            "call into it for `RemoteStart`, `Reset`, etc.)."
        ),
        json_schema_extra={
            "category": "grpc_server",
            "impact": "Same as WS_HOST: which NIC accepts gRPC.",
            "secret": False,
            "stability": "structural",
        },
    )
    grpc_port: int = Field(
        default=50051,
        ge=1,
        le=65535,
        description="Port the gRPC server listens on.",
        json_schema_extra={
            "category": "grpc_server",
            "impact": (
                "All sibling services must agree on this; changing it "
                "requires a coordinated rollout."
            ),
            "secret": False,
            "stability": "structural",
        },
    )

    # ---- REST server (ADR-0026, E3-7..E3-8) -----------------------------
    rest_enabled: bool = Field(
        default=True,
        description=(
            "Whether to start the in-process REST server alongside WS "
            "and gRPC. Set to False in shapes that share this image but "
            "should not serve HTTP (e.g. the clickhouse-ingestor sidecar)."
        ),
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "When False the gateway pod has no `/api/v1/*` surface; "
                "the backend cannot poll read state."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    rest_host: str = Field(
        default="0.0.0.0",
        description="Bind address for the inbound REST API (ADR-0026).",
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "Restricting from `0.0.0.0` to a specific NIC limits which "
                "network reaches the backend-facing REST surface."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    rest_port: int = Field(
        default=8080,
        ge=1,
        le=65535,
        description="Port the REST server listens on.",
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "Production network policy must allow only the backend / "
                "operator UI to reach this port — distinct from the WS "
                "(9000) charger-facing port."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    rest_inbound_tokens: SecretStr = Field(
        default=SecretStr(""),
        description=(
            "Comma-separated bearer tokens accepted on inbound REST "
            "requests. Multi-value to support rotation across consumers "
            "(eveys-backend, billing back-fill, operator UI). Each token "
            "must match exactly; whitespace is stripped."
        ),
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Empty allowlist + `rest_auth_disabled=False` (the "
                "default) → all inbound requests are rejected with 401. "
                "Stored as `SecretStr` (E5-7) so a stray `print(settings)` "
                "or unstructured-log dump shows the redacted placeholder; "
                "call `.get_secret_value()` at the explicit point of use."
            ),
            "secret": True,
            "stability": "tunable",
        },
    )
    rest_auth_disabled: bool = Field(
        default=False,
        description=(
            "Disable bearer-token validation entirely. Dev / local / "
            "unit-test convenience only — never set in production."
        ),
        json_schema_extra={
            "category": "auth",
            "impact": (
                "When True the gateway accepts any (or no) Authorization "
                "header on `/api/v1/*`. The boot-time log line "
                "`rest_auth.disabled=True` makes a forgotten flip "
                "obvious in any log review."
            ),
            "secret": False,
            "stability": "dev-only",
        },
    )
    rest_default_page_size: int = Field(
        default=100,
        ge=1,
        le=10_000,
        description="Default `limit` for cursor-paginated read endpoints.",
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "Higher → fewer round-trips for the backend, more rows "
                "per response and per query. Lower → opposite."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    rest_max_page_size: int = Field(
        default=500,
        ge=1,
        le=10_000,
        description="Hard cap on `limit` for cursor-paginated read endpoints.",
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "Operators can lower this to defend against a misbehaving "
                "client requesting huge pages. The contract spec promises "
                "1..500; raising past 500 is a contract change."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    rest_openapi_enabled: bool = Field(
        default=False,
        description=(
            "Mount OpenAPI schema + Swagger UI + ReDoc on the gateway "
            "REST surface. Default False per ADR-0026 — the gateway "
            "does not self-publish a discoverable schema in production. "
            "Operators flip this to True in dev / staging / behind a "
            "VPN to get a clickable spec at `/api/v1/docs`."
        ),
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "When True the gateway serves three new paths under "
                "the REST port: `/api/v1/openapi.json`, `/api/v1/docs` "
                "(Swagger UI), and `/api/v1/redoc`. Auth still applies "
                "to these paths — only token-bearers can read the spec. "
                "A boot-time WARNING log makes a forgotten flip "
                "obvious in any log review. The static spec at "
                "`docs/api/openapi.yaml` is regenerated by "
                "`make openapi-export` and is the canonical artifact "
                "for sharing with backend teams / Postman."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    admin_restart_enabled: bool = Field(
        default=False,
        description=(
            "Allow `POST /api/v1/admin/restart` to terminate the "
            "process so the container's restart policy respawns it. "
            "Default False — even with the admin token, the endpoint "
            "returns 503 until an operator opts in by setting this. "
            "Operators wire this to the Console UI's restart button "
            "when they want config-key changes that need a process "
            "restart (Kafka topic, port, JWT secret) to be drivable "
            "from the browser instead of via SSH."
        ),
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "When True, a token-bearing caller can shut the "
                "gateway down at will. Cluster impact depends on the "
                "supervisor: under Docker Compose with restart: "
                "unless-stopped the process comes back within seconds; "
                "under k8s the Deployment respawns the pod. In-flight "
                "chargers see a clean WS close via the existing drain "
                "in `shutdown.py` before the process exits. "
                "A 500ms gap between the 202 response and the actual "
                "SIGTERM gives the Console UI's overlay time to start "
                "polling `/api/v1/health`."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    admin_restart_debounce_seconds: float = Field(
        default=5.0,
        description=(
            "Minimum gap between accepted restart requests. A second "
            "POST inside this window returns 202 but does NOT schedule "
            "another exit — guards against double-clicks and the "
            "Console UI's overlay racing the operator's button."
        ),
        json_schema_extra={
            "category": "rest_server",
            "impact": "Per-pod, in-memory. Not persisted across restarts.",
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- SSE event stream (ADR-0030) ------------------------------------
    sse_enabled: bool = Field(
        default=False,
        description=(
            "Mount the Server-Sent Events endpoint "
            "`GET /api/v1/charge-points/{cp_id}/events`. Off by default so "
            "pods that never serve operator UIs don't open the per-pod "
            "Kafka consumer the SSE bus uses. Flip on for any pod that "
            "front-ends the Console / operator REST surface."
        ),
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "When True the gateway starts one extra AIOKafkaConsumer "
                "subscribed to the seven topics keyed by `cp_id`. The "
                "consumer's group_id is randomized per pod (non-durable, "
                "auto_offset_reset='latest'): SSE tails from now, never "
                "replays history. Off pods stay zero-cost."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    sse_kafka_group_prefix: str = Field(
        default="eveys-ocpp-sse",
        description=(
            "Prefix for the per-pod Kafka consumer-group id used by the "
            "SSE bus. The full id is `<prefix>-<pod_id>-<random>` so each "
            "pod gets its own group and no rebalances happen across pods."
        ),
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "Renaming detaches the in-flight SSE consumers on rollout "
                "and they start at `latest`, which is correct — tail-from-"
                "now is the spec. Don't share this prefix with the "
                "ClickHouse ingestor's group; the ingestor needs durable, "
                "shared offsets."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    sse_queue_max_size: int = Field(
        default=256,
        ge=1,
        le=10_000,
        description=(
            "Bounded queue size per SSE subscriber. When a slow client "
            "fills its queue, the bus drops that subscriber's stream "
            "(closes with an `error` event) rather than block the Kafka "
            "consumer and stall every other subscriber on the pod."
        ),
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "Smaller queue → faster drop of slow clients, less RAM. "
                "Larger queue → more tolerance for brief operator-side "
                "pauses (browser tab backgrounding, GC). 256 holds "
                "~10s of MeterValues at the busiest realistic CP rate."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    sse_heartbeat_seconds: float = Field(
        default=20.0,
        gt=0.0,
        le=300.0,
        description=(
            "Idle-stream heartbeat interval. The SSE endpoint emits a "
            "comment line (`:\\n\\n`) at this cadence so intermediate "
            "proxies don't close an idle connection."
        ),
        json_schema_extra={
            "category": "rest_server",
            "impact": (
                "Lower → more keep-alive traffic, faster proxy-drop "
                "detection. Higher → less traffic, longer time-to-detect "
                "a dead intermediate. Envoy's idle timeout is 1h by "
                "default; the 20s default sits well inside it."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Kafka producer (ADR-0019) --------------------------------------
    kafka_brokers: str = Field(
        default="localhost:9092",
        description="Kafka bootstrap servers (comma-separated host:port).",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": (
                "Wrong broker → producer cannot start, gateway exits at "
                "boot. Inside the compose network use the INTERNAL listener "
                "(`kafka:29092`); from the host use `localhost:9092`."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_acks: Literal["all", "1", "0"] = Field(
        default="all",
        description=(
            "Producer ack mode. `all` waits for full ISR (durable to "
            "leader crash); `1` only the leader; `0` fire-and-forget."
        ),
        json_schema_extra={
            "category": "kafka_producer",
            "impact": (
                "Lowering trades durability for latency. `tx.started` is on "
                "the financial path — never lower in production. ADR-0019."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    kafka_enable_idempotence: bool = Field(
        default=True,
        description="aiokafka producer-side dedup on retry.",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": (
                "Disabling lets a retried-after-lost-ack request duplicate. "
                "Pairs with E2-11's inbound replay dedup; both layers exist "
                "for defence in depth."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    kafka_linger_ms: int = Field(
        default=5,
        ge=0,
        le=1000,
        description="How long the producer waits to batch before sending (ms).",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": (
                "Lower → tighter `cp.meter` end-to-end latency, smaller "
                "batches, higher per-message overhead. Higher → bigger "
                "batches, more delay before billing-relevant `tx.started` "
                "lands. ADR-0019 § 'Per-topic linger'."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    kafka_request_timeout_ms: int = Field(
        default=30_000,
        ge=1_000,
        le=120_000,
        description="How long a single produce request waits for the broker (ms).",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": (
                "Tighter than aiokafka's 40 s default so a stuck broker "
                "trips the handler's publish-failed log path quickly. "
                "Raising hides broker-stall incidents from observability."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    kafka_retry_backoff_ms: int = Field(
        default=200,
        ge=10,
        le=10_000,
        description="Wait between aiokafka retries on a recoverable error (ms).",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": (
                "Lower → faster recovery from transient broker blips, more "
                "load on a struggling broker. Higher → opposite."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    transaction_outbox_poll_seconds: float = Field(
        default=1.0,
        gt=0,
        le=60,
        description="Pause between bounded physical Stop outbox publication cycles.",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": "Changes retry cadence after restart; pending envelopes remain retained.",
            "secret": False,
            "stability": "tunable",
        },
    )
    transaction_outbox_batch_size: int = Field(
        default=100,
        ge=1,
        le=1000,
        description="Maximum rows attempted in one physical Stop outbox cycle.",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": (
                "Bounds per-cycle PG locks and broker work; pending events are not discarded."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    transaction_outbox_publish_timeout_seconds: float = Field(
        default=5.0,
        gt=0,
        le=60,
        description="Hard deadline for a single outbox broker ACK; failures remain pending.",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": "Bounds locked-row publish latency; ambiguous ACKs may replay the same UUID.",
            "secret": False,
            "stability": "tunable",
        },
    )
    transaction_outbox_cycle_timeout_seconds: float = Field(
        default=30.0,
        gt=0,
        le=300,
        description="Hard deadline for one outbox cycle, including PG operations.",
        json_schema_extra={
            "category": "kafka_producer",
            "impact": "Bounds one publication slice and PG observation; cancelled marks roll back.",
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Kafka topics (frozen v1 contract; ADR-0018) --------------------
    # The four topic names are part of the frozen v1 contract with downstream
    # consumers (proto/events/v1/events.proto). Renaming is an externally
    # visible breaking change — treat as structural.
    kafka_topic_cp_connected: str = Field(
        default="cp.connected",
        description=(
            "WS-connect events. Source for the `cp.online` webhook. "
            "Published by the WS server immediately after the registry "
            "marks the charger online."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_disconnected: str = Field(
        default="cp.disconnected",
        description=(
            "WS-disconnect events. Source for the `cp.offline` webhook. "
            "Published by the WS server only when the registry's "
            "compare-and-delete confirms we still owned the key (so a "
            "reconnect-to-different-pod race never produces a spurious "
            "offline event)."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_offline_duration: str = Field(
        default="cp.offline_duration",
        description=(
            "Per-CP offline-duration events. Emitted on reconnect when the "
            "gateway finds the marker its prior disconnect left in Redis; "
            "carries went_offline_at, came_online_at and offline_seconds. "
            "ClickHouse `cp_offline_duration` is ingested from this topic."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_heartbeat: str = Field(
        default="cp.heartbeat",
        description=(
            "OCPP `Heartbeat` events. Source for the `cp.heartbeat` "
            "webhook the backend uses to keep `station_devices.last_online` "
            "fresh between WS connect / disconnect lifecycle events."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_meter: str = Field(
        default="cp.meter",
        description=(
            "Firehose topic for `MeterValues`. ClickHouse ingestor consumes from here (E2-14)."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": (
                "Renaming detaches every existing consumer (ClickHouse ingestor, billing pipeline)."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_boot: str = Field(
        default="cp.boot",
        description="`BootNotification` events.",
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_status: str = Field(
        default="cp.status",
        description="`StatusNotification` events.",
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_firmware_status: str = Field(
        default="cp.firmware_status",
        description=(
            "`FirmwareStatusNotification` events. Source for the "
            "`cp.firmware_status_changed` webhook. Low volume (a few "
            "per charger per firmware-update lifecycle)."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_diagnostics_status: str = Field(
        default="cp.diagnostics_status",
        description=(
            "`DiagnosticsStatusNotification` events. Source for the "
            "`cp.diagnostics_status_changed` webhook. Low volume "
            "(a few per charger per diagnostics-upload lifecycle)."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_tx_started: str = Field(
        default="tx.started",
        description="`StartTransaction` events (financial path).",
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_tx_stopped: str = Field(
        default="tx.stopped",
        description=(
            "`StopTransaction` events emitted after a successful DB "
            "commit. Belt-and-braces signal alongside the synchronous "
            "`/sessions/close` REST call — see "
            "`docs/integration/03-webhooks.md`."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_security_event: str = Field(
        default="cp.security_event",
        description=(
            "`SecurityEventNotification` events from chargers "
            "(OCPP 1.6 Security Whitepaper §4). Audit-grade; "
            "downstream SIEM consumers tail this for alerting on "
            "invalid signatures, cert tampering, etc."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_credential_rotated: str = Field(
        default="cp.credential_rotated",
        description=(
            "Per-charger Basic Auth credential rotations (TC_073). "
            "Emitted when an operator sets, rotates, or removes a "
            "charger's password via the REST surface. Audit-grade; "
            "SIEM consumers tail this alongside `cp.security_event`. "
            "The password is never carried in the payload."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_csr_submitted: str = Field(
        default="cp.csr_submitted",
        description=(
            "`SignCertificate` CSRs from chargers (OCPP 1.6 Security "
            "Whitepaper §4.13). Operator review hook — the gateway "
            "persists each CSR to `pending_certificate_signings` and "
            "publishes here so external systems can observe pending "
            "work. The actual signing pipeline is a separate concern."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_topic_cp_ocpp_frames: str = Field(
        default="cp.ocpp_frames",
        description=(
            "Every OCPP frame on the WS, both directions, keyed by "
            "`cp_id`. Inbound (CP → gateway) frames are published just "
            "after `unpack()` succeeds; outbound (gateway → CP) frames "
            "are published after a successful socket send. The raw "
            "JSON the wire actually carried is included verbatim. "
            "Best-effort: publish failures are logged and counted but "
            "are bounded by a short deadline on the WS path. Volume is high — the Console's "
            "NDJSON event log is the intended consumer, not the "
            "ClickHouse Kafka-engine table."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Renaming detaches every existing consumer.",
            "secret": False,
            "stability": "structural",
        },
    )
    kafka_publish_ocpp_frames: bool = Field(
        default=True,
        description=(
            "Master switch for the cp.ocpp_frames publish. Disable to "
            "stop publishing raw frames without rebuilding (e.g. during "
            "an incident where the topic is overwhelming a downstream "
            "consumer). The existing digest topics — cp.boot, "
            "cp.status, cp.meter, tx.started — are unaffected."
        ),
        json_schema_extra={
            "category": "kafka_topics",
            "impact": "Disables the audit log; downstream gaps until re-enabled.",
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_frame_publish_timeout_seconds: float = Field(
        default=0.25,
        gt=0,
        le=5,
        description="Hard best-effort raw frame publish deadline; timeout records an audit gap.",
        json_schema_extra={
            "category": "kafka_topics",
            "impact": (
                "Caps WS-path audit latency after restart; timeout may leave a frame audit gap."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Redis (online registry + pub/sub bus, ADR-0016) ----------------
    redis_url: str = Field(
        default="redis://localhost:6379/0",
        description=(
            "Single Redis client shared by registry, command bus, "
            "idempotency cache, Authorize cache."
        ),
        json_schema_extra={
            "category": "redis",
            "impact": ("Wrong DSN → gateway exits at boot. Compose uses `redis://redis:6379/0`."),
            "secret": False,
            "stability": "structural",
        },
    )
    redis_online_ttl_seconds: int = Field(
        default=120,
        ge=30,
        le=600,
        description=(
            "TTL on `cp:online:{cp_id}` keys. Heartbeat refreshes the key; "
            "if the charger goes silent the key expires and the charger "
            "is considered offline."
        ),
        json_schema_extra={
            "category": "redis",
            "impact": (
                "120 s aligns with OCPP 1.6 default heartbeat 60 s — gives "
                "~2 missed heartbeats before declaring offline. Lower → "
                "quicker offline detection but more false positives on "
                "flaky links."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Identity (Kubernetes downward-API) -----------------------------
    pod_id: str = Field(
        default_factory=lambda: socket.gethostname(),
        description=(
            "Identity of this pod for cross-pod routing. The Redis registry "
            "records 'charger X is held by pod Y'."
        ),
        json_schema_extra={
            "category": "identity",
            "impact": (
                "In Kubernetes set this from the downward API: "
                "`valueFrom: { fieldRef: { fieldPath: metadata.name } }`. "
                "Two pods with the same `pod_id` will fight over charger "
                "ownership."
            ),
            "secret": False,
            "stability": "structural",
        },
    )

    # ---- Postgres -------------------------------------------------------
    db_url: SecretStr = Field(
        default=SecretStr("postgresql+asyncpg://eveys:eveys@localhost:5432/eveys_ocpp"),
        description=(
            "SQLAlchemy async DSN for the gateway's relational state "
            "(charge points, transactions, reservations, profiles). "
            "Stored as `SecretStr` (E5-7) — the embedded password "
            "never appears in `repr(settings)` / log dumps."
        ),
        json_schema_extra={
            "category": "postgres",
            "impact": (
                "Wrong DSN → gateway exits at boot. Schema changes go "
                "through Alembic — never edit the DB directly. The default "
                "carries the dev password; production DSNs always carry a "
                "real password and must be handled as a secret."
            ),
            "secret": True,
            "stability": "structural",
        },
    )
    db_pool_size: int = Field(
        default=10,
        ge=1,
        le=100,
        description="SQLAlchemy connection-pool size per gateway pod.",
        json_schema_extra={
            "category": "postgres",
            "impact": (
                "Higher → more concurrent DB load capacity per pod, more "
                "idle connections. Total DB connections = "
                "`pool_size + max_overflow` x number of pods."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    db_max_overflow: int = Field(
        default=20,
        ge=0,
        le=200,
        description="Extra connections allowed beyond pool size during bursts.",
        json_schema_extra={
            "category": "postgres",
            "impact": (
                "Set together with `DB_POOL_SIZE`. Postgres' "
                "`max_connections` ceiling is the hard limit."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Logging --------------------------------------------------------
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO",
        description="Minimum log level emitted.",
        json_schema_extra={
            "category": "logging",
            "impact": (
                "`DEBUG` produces several per-message lines per charger — "
                "high volume on a real fleet; use only briefly to "
                "investigate an incident."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    log_json: bool = Field(
        default=True,
        description="Emit JSON logs (machine-readable) vs console (developer-readable).",
        json_schema_extra={
            "category": "logging",
            "impact": (
                "Production sets `true` so the log aggregator parses fields. "
                "Local dev sets `false` for readability."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- OCPP defaults --------------------------------------------------
    heartbeat_interval_seconds: int = Field(
        default=60,
        ge=30,
        le=86400,
        description=("Sent back in `BootNotification.interval`; the charger pings us this often."),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Lower → quicker offline detection at the cost of fleet-"
                "wide heartbeat traffic. Coordinate with "
                "`REDIS_ONLINE_TTL_SECONDS` (rule of thumb: TTL ~= 2x "
                "heartbeat). 60 s pairs with the default 120 s online "
                "TTL — 2 missed heartbeats triggers offline detection. "
                "The OCPP-1.6 spec doesn't mandate a value; 300 s was "
                "the previous gateway default."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    meter_value_sample_interval_seconds: int = Field(
        default=15,
        ge=5,
        le=3600,
        description=(
            "Value pushed to every charger after `BootNotification.Accepted` via "
            "`ChangeConfiguration(MeterValueSampleInterval=…)`. Sets how often the "
            "charger sends `MeterValues` during a transaction."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Lower → finer-grained power/energy charts on the operator "
                "console, more `MeterValues` frames per session (and more "
                "Kafka/ClickHouse traffic). 15 s is fine for AC sessions on "
                "the order of hours; consider 5-10 s for short fast-charge "
                "sessions if you want sub-minute resolution. Pushed best-"
                "effort: a charger that rejects the configuration key is "
                "logged but does not fail boot. See "
                "https://github.com/eveys-mobility/OCPP/issues/238."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- OCPP boot configs ---------------------------------------------
    # Pushed to every charger after `BootNotification.Accepted`. Operators
    # tune these from the Console's "OCPP boot configs" page; the values flow
    # through the same runtime-overrides path as `meter_value_sample_
    # interval_seconds`, so a change applies on the *next* boot without
    # restarting the gateway. Best-effort delivery — a charger that
    # rejects a key (read-only, unknown on older firmware, key not
    # supported by the vendor profile) is logged and we move on; an
    # operator can fix the value or remove it from the push via the
    # admin/config endpoint.
    #
    # The CSV measurand list mirrors what the user spec (#0014) prescribes
    # and is identical for sampled/aligned/stop-txn variants; chargers
    # that don't implement a particular measurand will drop it but the
    # key itself stays accepted. Default of empty string means "skip
    # pushing this key entirely" — leave a charger's vendor default
    # alone instead of clobbering it with a value the operator never
    # set.
    ocpp_cfg_heartbeat_interval_seconds: int = Field(
        default=60,
        ge=10,
        le=86400,
        description=(
            "Pushed to chargers as `ChangeConfiguration(HeartbeatInterval=…)` "
            "after each Accepted boot. Mirrors the value placed in "
            "`BootNotificationResponse.interval` — pushing it explicitly "
            "catches firmwares that ignore the response field."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Lower → quicker offline detection but more heartbeat "
                "traffic. Coordinate with `REDIS_ONLINE_TTL_SECONDS` "
                "(rule of thumb: TTL ~= 2x heartbeat)."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    # Measurand-list keys (MeterValuesAlignedData / MeterValuesSampledData
    # / StopTxnAlignedData / StopTxnSampledData) are deliberately NOT
    # pushed in the post-boot burst. They're charger-type-specific (AC
    # rigs carry `Current.Export`, DC rigs carry `SoC`), and
    # BootNotification doesn't carry a trustworthy AC/DC signal —
    # vendor/model strings vary wildly and the operator would have to
    # label every charger by hand. Operators that need to set them per
    # charger should use
    # `POST /api/v1/charge-points/{cp_id}/commands/change-configuration`.
    ocpp_cfg_connection_time_out_seconds: int = Field(
        default=30,
        ge=1,
        le=600,
        description=(
            "OCPP `ConnectionTimeOut` — how long the charger keeps a "
            "connector reserved after an Authorize before requiring a new "
            "swipe."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Higher → drivers can take longer between authorising and "
                "plugging in; lower → connector frees up sooner if the "
                "driver walks away."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_transaction_message_attempts: int = Field(
        default=3,
        ge=1,
        le=20,
        description=(
            "OCPP `TransactionMessageAttempts` — how many times the charger "
            "re-sends a transaction-related CALL (StartTransaction / "
            "StopTransaction / MeterValues) before giving up while offline."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Higher → more recovery against transient outages at the "
                "cost of buffer pressure on the charger."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_transaction_message_retry_interval_seconds: int = Field(
        default=2,
        ge=1,
        le=3600,
        description=(
            "OCPP `TransactionMessageRetryInterval` — base backoff between "
            "retries of transaction-related CALLs while offline."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Combines with `ocpp_cfg_transaction_message_attempts` for the total retry window."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_stop_transaction_on_ev_side_disconnect: bool = Field(
        default=True,
        description=(
            "OCPP `StopTransactionOnEVSideDisconnect` — whether the charger "
            "ends the transaction when the cable is unplugged from the EV. "
            "With true the charger sends StopTransaction (reason "
            "EVDisconnected) itself and queues it while offline."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "False leaves the transaction open after unplug (connector "
                "goes SuspendedEV) until a RemoteStop or local stop."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_stop_transaction_on_invalid_id: bool = Field(
        default=True,
        description=(
            "OCPP `StopTransactionOnInvalidId` — whether the charger stops a "
            "running transaction when the StartTransaction reply carries an "
            "idTagInfo status other than Accepted (for example a session it "
            "started offline for a tag the CSMS then refuses)."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "False lets the charger keep delivering energy for a tag the "
                "CSMS refused; such a session cannot be billed."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_allow_offline_tx_for_unknown_id: bool = Field(
        default=False,
        description=(
            "OCPP `AllowOfflineTxForUnknownId` — whether a charger that is "
            "offline starts a transaction for an idTag it cannot check "
            "locally."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "True lets unknown cards charge during an outage; the CSMS "
                "may refuse the tag once the StartTransaction is delivered."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_websocket_ping_interval_seconds: int = Field(
        default=30,
        ge=5,
        le=3600,
        description=(
            "OCPP `WebSocketPingInterval` — how often the charger sends a "
            "WebSocket ping frame to keep the connection warm through "
            "NAT / load-balancer idle timeouts. This is pushed TO the "
            "charger after boot; it does not affect the gateway's own "
            "keepalive, which is `ws_keepalive_ping_interval_seconds`."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Lower → faster detection of half-open TCP at the cost of "
                "more WS frames. 30 s is below most cloud LB idle limits "
                "(60-120 s)."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    # ISO 15118 Plug-and-Charge keys. Vendor-specific in OCPP 1.6 (the
    # spec doesn't standardise PnC configuration keys), but three names
    # have converged across major DC vendors and are what the ISO
    # 15118-3 profile expects to see. Pushed as `ChangeConfiguration`
    # after boot so a DC rig doesn't silently negotiate PnC against a
    # gateway that isn't wired for it — the safe default is "PnC off,
    # trust offline contracts if the charger falls through anyway."
    ocpp_cfg_iso15118_pnc_enabled: bool = Field(
        default=False,
        description=(
            "OCPP `ISO15118PnCEnabled` — whether the charger runs the "
            "ISO 15118 Plug-and-Charge auth flow. Off by default: the "
            "gateway doesn't yet forward contract certificates to the "
            "backend, so enabling this without a CSMS-side PnC path "
            "would leave the charger negotiating against nothing."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Turn on ONLY when the backend has an ISO 15118 contract "
                "cert validation path. Otherwise the charger will accept "
                "a PnC session and the CSMS won't know how to bill it."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_plug_and_charge_mode: int = Field(
        default=0,
        ge=0,
        le=2,
        description=(
            "OCPP `PlugandChargeMode` — vendor-common tri-state for "
            "how a PnC-capable charger picks between EIM (external "
            "identification like RFID) and PnC. 0=EIM only, 1=EIM "
            "preferred / PnC fallback, 2=PnC preferred. Default 0 "
            "hard-disables PnC at the charger — pairs with the "
            "`ISO15118PnCEnabled=false` default so a DC rig can't "
            "silently negotiate PnC against a CSMS that isn't wired "
            "for it. Bump to 1 or 2 only after the backend has a "
            "contract-cert validation path."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Set to 1 for EIM-preferred with PnC fallback; set to 2 "
                "only when PnC is production-ready end-to-end. Ignored "
                "by chargers that don't advertise ISO 15118."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_contract_validation_offline: bool = Field(
        default=True,
        description=(
            "OCPP `ContractValidationOffline` — whether the charger "
            "trusts a locally-cached ISO 15118 contract certificate "
            "when it can't reach the CSMS for online validation. On "
            "by default: matches the ISO 15118-3 recommendation and "
            "keeps DC sessions starting during transient outages."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Turn off if operator policy requires online-only "
                "contract checks (accepts the risk that PnC sessions "
                "fail during backend outages)."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Post-boot ChangeConfiguration push: kill switch + trim ---------
    #
    # The push replays on EVERY reconnect. For a charger that is already
    # reconnecting frequently, that means a burst of sequential CALLs
    # every couple of minutes, which is a suspect whenever a specific
    # vendor flaps and the rest of the fleet does not. These two knobs
    # exist so that can be tested — and mitigated — without a deploy:
    # both are runtime-overridable and take effect on the next boot.
    ocpp_cfg_post_boot_push_enabled: bool = Field(
        default=True,
        description=(
            "Master switch for the post-boot `ChangeConfiguration` push. "
            "When False the gateway accepts the BootNotification and pushes "
            "nothing, leaving the charger on its own stored configuration."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Turning this off stops the gateway from converging chargers "
                "onto the configured defaults — existing chargers keep "
                "whatever they were last set to, and new ones arrive with "
                "vendor defaults. The diagnostic use is to prove whether the "
                "push itself is what a flapping charger cannot survive: "
                "disable, watch the boot rate for that vendor, re-enable."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ocpp_cfg_post_boot_push_skip_keys: str = Field(
        default="",
        description=(
            "Comma-separated OCPP configuration keys to omit from the "
            "post-boot push, e.g. "
            "`ISO15118PnCEnabled,PlugandChargeMode,ContractValidationOffline`. "
            "Matched case-insensitively against the OCPP key name; unknown "
            "names are ignored. Empty (the default) pushes every key."
        ),
        json_schema_extra={
            "category": "ocpp_defaults",
            "impact": (
                "Finer-grained than the master switch: drops individual keys "
                "while the rest still converge. Use it for keys a given "
                "firmware answers `NotSupported` — they cost a round trip on "
                "every reconnect and change nothing."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Cross-pod command bus (ADR-0016) -------------------------------
    bus_request_timeout_seconds: int = Field(
        default=30,
        ge=1,
        le=120,
        description="How long a requesting pod waits for a cross-pod reply.",
        json_schema_extra={
            "category": "cross_pod_bus",
            "impact": (
                "Defaults to the 30 s OCPP request ceiling — the bus "
                "shouldn't add headroom over the underlying call. Raising "
                "risks letting an OCPP RPC outlive the charger's own "
                "timeout."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Idempotency cache (E2-11) --------------------------------------
    idempotency_ttl_seconds: int = Field(
        default=300,
        ge=30,
        le=3600,
        description="Window for treating a repeat `(cp_id, message_id)` as a replay.",
        json_schema_extra={
            "category": "idempotency",
            "impact": (
                "OCPP retry storms resolve within seconds; 5 min gives "
                "ample margin. Longer windows accumulate keys without "
                "benefit; OCPP message_ids are UUIDs and never reused "
                "across power cycles."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- ClickHouse ingestion sidecar (ADR-0020) ------------------------
    # The ingestor is a separate process (`python -m
    # eveys_ocpp.clickhouse.ingestor`); these settings configure it but
    # the gateway itself does not connect to ClickHouse.
    clickhouse_host: str = Field(
        default="localhost",
        description="Where the ingestor + migrator find ClickHouse.",
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": "Compose uses `clickhouse`.",
            "secret": False,
            "stability": "structural",
        },
    )
    clickhouse_port: int = Field(
        default=9000,
        ge=1,
        le=65535,
        description=(
            "Native protocol port (8123 is HTTP, 9000 is native). The "
            "ingestor uses native; the migrator uses HTTP."
        ),
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "If you change this you must also update the migrator's "
                "`--port` if it differs from 8123."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    clickhouse_db: str = Field(
        default="eveys_ocpp",
        description="ClickHouse database name.",
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": ("Schema migrations target this DB; the migrator creates it on first run."),
            "secret": False,
            "stability": "structural",
        },
    )
    clickhouse_ingestor_group: str = Field(
        default="eveys-ocpp-clickhouse-ingestor",
        description=(
            "Kafka consumer-group ID for the ingestor. Multiple replicas "
            "share this group; Kafka rebalances partitions across them."
        ),
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "Renaming forces all consumers to re-read from the "
                "configured offset (typically earliest)."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    clickhouse_ingestor_batch_size: int = Field(
        default=500,
        ge=1,
        le=10_000,
        description="Flush threshold in rows.",
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "Lower → smaller batches, more INSERT round-trips, lower "
                "tail latency. Higher → opposite. ADR-0020 § 'Batch size "
                "vs latency'."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    clickhouse_ingestor_batch_max_seconds: float = Field(
        default=5.0,
        ge=0.1,
        le=60.0,
        description="Flush threshold in seconds (whichever-comes-first with `BATCH_SIZE`).",
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "Lower → less worst-case ingestion delay; ClickHouse "
                "handles many small batches less efficiently than a few "
                "large ones."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    clickhouse_ingestor_max_flush_failures: int = Field(
        default=10,
        ge=1,
        le=10_000,
        description=(
            "Consecutive INSERT failures before the ingestor exits "
            "non-zero so the supervisor (docker compose, kubernetes) "
            "restarts it. Without this the process loops forever on a "
            "wedged pipeline (wrong CH instance, missing schema, "
            "type mismatch) and silently drops fresh events while the "
            "Kafka consumer-group offset never advances."
        ),
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "Lower → faster CrashLoopBackOff signal at the cost of "
                "tolerating fewer transient blips. Higher → more "
                "patience for a flaky CH at the cost of a longer dead "
                "window before the operator finds out."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    health_ingestor_probe_enabled: bool = Field(
        default=True,
        description=(
            "Sample the ingestor's Kafka consumer-group lag in the "
            "background and report it as `components.ingestor` on "
            "`/api/v1/health`. Read-only: the gateway never joins the "
            "ingestor's group or commits for it."
        ),
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "False reports the ingestor as `unconfigured`, which does "
                "not degrade overall health. Only for deployments that run "
                "without the ingestor."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    health_ingestor_probe_interval_seconds: float = Field(
        default=10.0,
        ge=1.0,
        le=300.0,
        description="How often the gateway samples the ingestor's consumer-group lag.",
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "Each sample is four small broker requests. A sample older "
                "than three intervals is reported as `unknown`."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    health_ingestor_lag_threshold_messages: int = Field(
        default=1000,
        ge=1,
        description=(
            "Total unarchived messages across the ingested topics above "
            "which the ingestor is reported as `lagging`."
        ),
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "Must stay above the normal in-flight batch "
                "(`EVEYS_OCPP_CLICKHOUSE_INGESTOR_BATCH_SIZE`), or a healthy ingestor "
                "flaps to `lagging` under load."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    health_ingestor_stall_seconds: float = Field(
        default=60.0,
        ge=10.0,
        le=3600.0,
        description=(
            "A partition with pending messages whose committed offset has "
            "not moved for this long marks the ingestor as `stalled`."
        ),
        json_schema_extra={
            "category": "clickhouse_ingest",
            "impact": (
                "Must stay well above "
                "`EVEYS_OCPP_CLICKHOUSE_INGESTOR_BATCH_MAX_SECONDS`. "
                "Lower → a dead ingestor shows sooner; higher → tolerates "
                "longer ClickHouse INSERT retries before reporting."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Backend integration (ADR-0023, E3-2..E3-6) ---------------------
    backend_base_url: str = Field(
        default="",
        description=(
            "Base URL the gateway calls into. Empty leaves the backend "
            "unconfigured: fresh authorization and every new physical Start "
            "are refused. Existing physical Meter/Stop flows still require "
            "their persisted owner/binding checks; no new grant is inferred."
        ),
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "Production admission requires a configured backend URL, "
                "valid service token and verified TLS. An empty URL leaves "
                "new sessions fail-closed; local/mock Accepted fallback is obsolete."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    backend_token: SecretStr = Field(
        default=SecretStr(""),
        description=(
            "Token used in `Authorization: Bearer ...` against the backend. "
            "Stored as `SecretStr` (E5-7) — call `.get_secret_value()` at "
            "the HTTP client boundary; never log."
        ),
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "Vault provisioning lands with the Helm chart in E5-1; "
                "until then the operator handles `EVEYS_OCPP_BACKEND_TOKEN` "
                "via the platform's existing secret-management story (k8s "
                "Secret, AWS Secrets Manager, etc.)."
            ),
            "secret": True,
            "stability": "tunable",
        },
    )
    outbound_tls_verify: bool = Field(
        default=True,
        description=(
            "Whether to verify TLS certificates on every outbound "
            "connection the gateway makes — both the backend HTTP "
            "client (Authorize / sessions/open / sessions/close / "
            "charge-points/register) and the webhook dispatcher. "
            "Default True for production. Local dev with a self-signed "
            "cert (e.g. https://toger.test) sets this to False so the "
            "gateway doesn't slam the circuit breaker on every "
            "Authorize and the webhook delivery doesn't fail every "
            "attempt. Setting False in production silently disables a "
            "real security control — boot logs a loud warning to make "
            "that obvious in case it ever ships by accident."
        ),
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "False allows MITM against the backend AND webhook "
                "legs. Acceptable for local dev; never in production. "
                "Phase 5 vault work (E5-7) will swap this for proper "
                "CA-bundle config per leg."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_timeout_authorize_seconds: float = Field(
        default=5.0,
        ge=0.1,
        le=30.0,
        description="HTTP timeout for the Authorize call (seconds).",
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "Tighter values trip the gateway's offline fallback faster. "
                "The 30 s OCPP outer timeout is the hard ceiling."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_timeout_sessions_open_seconds: float = Field(
        default=8.0,
        ge=0.1,
        le=30.0,
        description="HTTP timeout for `POST /api/eveys/sessions/open` (StartTransaction).",
        json_schema_extra={
            "category": "backend_integration",
            "impact": "Same shape as Authorize.",
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_timeout_sessions_close_seconds: float = Field(
        default=10.0,
        ge=0.1,
        le=30.0,
        description="HTTP timeout for `POST /api/eveys/sessions/close` (StopTransaction).",
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "StopTransaction tolerates a longer wait — closing a "
                "session is less time-critical than opening one."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_timeout_default_seconds: float = Field(
        default=5.0,
        ge=0.1,
        le=30.0,
        description=(
            "Fallback timeout for any backend call without an explicit per-endpoint setting."
        ),
        json_schema_extra={
            "category": "backend_integration",
            "impact": ("Used by `charge-points/register` and any future endpoint."),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_retry_attempts_authorize: int = Field(
        default=1,
        ge=0,
        le=5,
        description="Retry attempts (excluding the first try) for Authorize.",
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "Higher → resilience to transient blips, more latency on "
                "persistent outages. Authorize is on the OCPP hot path — "
                "keep low."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_retry_attempts_sessions_open: int = Field(
        default=2,
        ge=0,
        le=5,
        description="Retry attempts for sessions/open.",
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "StartTransaction is billing-critical; spending more "
                "retries here is the right trade."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_retry_attempts_sessions_close: int = Field(
        default=3,
        ge=0,
        le=5,
        description="Retry attempts for sessions/close.",
        json_schema_extra={
            "category": "backend_integration",
            "impact": ("The most important: a missed Close = a session that never billed."),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_circuit_breaker_threshold: int = Field(
        default=5,
        ge=1,
        le=100,
        description="Open the breaker after this many consecutive failures.",
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "Lower → quicker degradation to offline mode under outage, "
                "more flapping during transient incidents."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_circuit_breaker_cooldown_seconds: float = Field(
        default=30.0,
        ge=1.0,
        le=600.0,
        description=(
            "How long the breaker stays open before letting one probe through (half-open)."
        ),
        json_schema_extra={
            "category": "backend_integration",
            "impact": ("Lower → faster recovery test but more load on a still-broken backend."),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_authorize_fallback: Literal["reject", "accept_offline"] = Field(
        default="reject",
        description=(
            "Legacy Authorize fallback setting retained for configuration "
            "compatibility. Backend unavailability returns Invalid for both "
            "values; accept_offline no longer grants a new authorization. "
            "Every new StartTransaction requires fresh backend admission."
        ),
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "Strict admission overrides the legacy offline grant. "
                "Neither value can authorize a new physical transaction offline."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_register_fallback: Literal["reject", "accept_offline"] = Field(
        default="accept_offline",
        description=(
            "What BootNotification returns when the backend's "
            "`/charge-points/register` endpoint is unreachable past the "
            "retry budget. `accept_offline` → `Accepted` with the "
            "configured heartbeat interval (the local DB row anchors "
            "reconciliation when the backend recovers). `reject` → "
            "`Rejected`, charger stops calling."
        ),
        json_schema_extra={
            "category": "backend_integration",
            "impact": (
                "Default `accept_offline` matches the contract's "
                "fail-soft model: a backend outage must not prevent "
                "chargers from booting. Every new physical transaction "
                "still requires fresh backend admission. Flip to `reject` only if the operator "
                "wants chargers offline during a backend incident."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Authorize cache (E3-4) --------------------------------------------
    backend_authorize_cache_enabled: bool = Field(
        default=True,
        description=(
            "Enable Redis caching of the Authorize result keyed on "
            "`(cp_id, id_tag)`. Cache hits short-circuit the backend "
            "round-trip on the OCPP hot path."
        ),
        json_schema_extra={
            "category": "authorize_cache",
            "impact": (
                "Disabling pushes every Authorize through the backend — "
                "useful for ops debugging when a stale cached "
                "`Blocked` is suspected. Re-enable as soon as the "
                "issue is understood."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    backend_authorize_cache_ttl_seconds: int = Field(
        default=30,
        ge=1,
        le=3600,
        description="TTL on cached Authorize entries.",
        json_schema_extra={
            "category": "authorize_cache",
            "impact": (
                "Short enough that `Blocked`/`Expired` decisions "
                "propagate within ~30 s; long enough to absorb depot-"
                "shift bursts (a fleet returning at once = same-tag "
                "taps within a minute). Drop toward 1 s for ops "
                "debugging."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- E3-9: outbound webhooks --------------------------------------------
    #
    # Per docs/integration/03-webhooks.md the gateway pushes signed events
    # at backend-configured URLs. One URL per event type, each independently
    # toggleable. Empty `webhook_base_url` disables the whole subsystem
    # (sidecars and dev runs without a backend skip the dispatcher entirely).
    webhook_base_url: str = Field(
        default="",
        description=(
            "Base URL the gateway POSTs webhook deliveries to. Empty "
            "disables the dispatcher entirely. Per-event URLs default "
            "to `<base>/<event-name>` and can be overridden individually."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Empty string = no webhook subsystem. Set to the "
                "backend's webhook receiver root URL to enable."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_secret: SecretStr = Field(
        default=SecretStr(""),
        description=(
            "Shared HMAC-SHA-256 secret used to sign every webhook "
            "delivery. The backend's receiver verifies the "
            "`X-Eveys-Signature` header against the same secret. "
            "Stored as `SecretStr` (E5-7); the dispatcher calls "
            "`.get_secret_value()` at the signing boundary."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Holds in vault. A leak lets an attacker forge "
                "delivery requests against the backend. Rotate via "
                "coordinated update (gateway + backend in lockstep)."
            ),
            "secret": True,
            "stability": "tunable",
        },
    )

    webhook_url_cp_boot: str = Field(
        default="",
        description=(
            "Override the URL for `cp.boot` events. Empty falls back "
            "to `<webhook_base_url>/cp-boot` when the base URL is set."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_cp_firmware_status: str = Field(
        default="",
        description=(
            "Override the URL for `cp.firmware_status_changed` events. "
            "Empty falls back to `<webhook_base_url>/cp-firmware-status-changed`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_cp_diagnostics_status: str = Field(
        default="",
        description=(
            "Override the URL for `cp.diagnostics_status_changed` events. "
            "Empty falls back to `<webhook_base_url>/cp-diagnostics-status-changed`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_cp_offline: str = Field(
        default="",
        description=(
            "Override the URL for `cp.offline` events. Empty falls "
            "back to `<webhook_base_url>/cp-offline`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_cp_online: str = Field(
        default="",
        description=(
            "Override the URL for `cp.online` events. Empty falls "
            "back to `<webhook_base_url>/cp-online`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_cp_status: str = Field(
        default="",
        description=(
            "Override the URL for `cp.status_changed` events. Empty "
            "falls back to `<webhook_base_url>/cp-status-changed`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_cp_heartbeat: str = Field(
        default="",
        description=(
            "Override the URL for `cp.heartbeat` events. Empty falls "
            "back to `<webhook_base_url>/cp-heartbeat`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_cp_meter: str = Field(
        default="",
        description=(
            "Override the URL for `cp.meter` MeterValues events. "
            "Empty falls back to `<webhook_base_url>/cp-meter`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "MeterValues are high-volume — at 10k chargers this "
                "is ~333 webhooks/second. Off by default (see "
                "`webhook_enable_cp_meter`); prefer Kafka."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_tx_started: str = Field(
        default="",
        description=(
            "Override the URL for `tx.started` events. Empty falls "
            "back to `<webhook_base_url>/tx-started`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_url_tx_stopped: str = Field(
        default="",
        description=(
            "Override the URL for `tx.stopped` events. Empty falls "
            "back to `<webhook_base_url>/tx-stopped`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Per-event routing override.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_cp_boot: bool = Field(
        default=True,
        description="Enable webhook delivery for `cp.boot` events.",
        json_schema_extra={
            "category": "webhooks",
            "impact": "Disable to silence boot-event pushes.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_cp_online: bool = Field(
        default=True,
        description=("Enable webhook delivery for `cp.online` events (charger WebSocket connect)."),
        json_schema_extra={
            "category": "webhooks",
            "impact": ("Pairs with `cp.offline` for backend-side online-state tracking."),
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_cp_firmware_status: bool = Field(
        default=True,
        description=(
            "Enable webhook delivery for `cp.firmware_status_changed` "
            "events (charger-reported firmware-update state-machine "
            "transitions). Low volume — a few events per charger per "
            "firmware-update lifecycle."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Disable to silence firmware-status pushes.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_cp_diagnostics_status: bool = Field(
        default=True,
        description=(
            "Enable webhook delivery for `cp.diagnostics_status_changed` "
            "events (charger-reported diagnostics-upload state-machine "
            "transitions). Low volume — a few events per charger per "
            "diagnostics-upload lifecycle."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": "Disable to silence diagnostics-status pushes.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_cp_offline: bool = Field(
        default=True,
        description=(
            "Enable webhook delivery for `cp.offline` events (charger "
            "WebSocket disconnect — only fired when this pod still "
            "owned the registry key, so a reconnect-to-different-pod "
            "race never produces a spurious offline event)."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": ("Pairs with `cp.online` for backend-side online-state tracking."),
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_cp_status: bool = Field(
        default=True,
        description="Enable webhook delivery for `cp.status_changed` events.",
        json_schema_extra={
            "category": "webhooks",
            "impact": "Disable to silence status-change pushes.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_cp_heartbeat: bool = Field(
        default=True,
        description=(
            "Enable webhook delivery for `cp.heartbeat` events. Drives "
            "the backend's `station_devices.last_online` refresh between "
            "connect / disconnect lifecycle events. Volume is one per "
            "charger per heartbeat interval (~30s default). Large fleets "
            "(>1k chargers) should disable this and rely on cp.status / "
            "reconnect-driven cp.online instead."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Disabling means `last_online` only advances on connect, "
                "status change, transaction events, or boot — an idle "
                "but-connected charger will look stale on the backend."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_cp_meter: bool = Field(
        default=True,
        description=(
            "Enable webhook delivery for `cp.meter` MeterValues "
            "events. **On by default** so a fresh install gets "
            "per-frame consumption rows into the backend's "
            "`charging_consumptions` table without extra wiring. "
            "Large operators should set this to `false` and consume "
            "the `cp.meter` Kafka topic directly — see impact."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "MeterValues are high-volume — ~333 webhooks/sec at "
                "10k chargers will saturate the dispatcher's HTTP "
                "pool. For fleets >100 chargers, prefer the Kafka "
                "consumer path."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_tx_started: bool = Field(
        default=True,
        description="Enable webhook delivery for `tx.started` events.",
        json_schema_extra={
            "category": "webhooks",
            "impact": "Disable to silence transaction-start pushes.",
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_enable_tx_stopped: bool = Field(
        default=True,
        description=(
            "Enable webhook delivery for `tx.stopped` events. Belt-and-"
            "braces signal alongside the synchronous `/sessions/close` "
            "REST call — see `docs/integration/03-webhooks.md`."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Disable to silence transaction-stop pushes; the "
                "synchronous `/sessions/close` is still made by the "
                "handler regardless."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_consumer_group: str = Field(
        default="eveys-ocpp-webhook-dispatcher",
        description=(
            "Kafka consumer group the webhook dispatcher uses to "
            "tail the four event topics. Distinct from the ClickHouse "
            "ingestor's group so the two pipelines run independently."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Changing this resets webhook consumer offsets. Keep "
                "stable unless intentionally replaying from earliest."
            ),
            "secret": False,
            "stability": "structural",
        },
    )

    webhook_request_timeout_seconds: float = Field(
        default=10.0,
        ge=1.0,
        le=120.0,
        description=(
            "Upper bound for a single webhook HTTP attempt, additionally "
            "limited by the remaining 55 s total HTTP/backoff budget. "
            "Exhaustion proceeds to a bounded 5 s durable backlog commit; "
            "only HTTP 2xx or committed backlog permits Kafka ACK."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Lower = faster failure detection. Higher values never "
                "extend the total synchronous delivery budget beyond "
                "60 s (55 s HTTP/backoff plus 5 s SQL commit)."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    webhook_max_attempts: int = Field(
        default=5,
        ge=1,
        le=20,
        description=(
            "Maximum HTTP attempts, including the first. The 55 s total "
            "HTTP/backoff budget may end retries sooner, followed by a "
            "bounded 5 s durable backlog commit. Failure without that "
            "commit retains the Kafka record without ACK."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Backoff follows 1, 5, 15, 30, 60 s, capped at 60 s for "
                "later attempts. A sleep that would exhaust the remaining "
                "55 s budget is skipped in favour of durable SQL enqueue. "
                "Raising this value never extends the wall-clock budget."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Webhook backlog (E3-9 tail) ------------------------------------
    #
    # When the dispatcher's attempt count or 55 s HTTP/backoff budget
    # exhausts, the envelope gets a bounded 5 s commit attempt in the
    # `webhook_delivery_backlog` Postgres table. A separate long-lived
    # task (`WebhookBacklogDrainer`) polls that table, re-attempts on a
    # coarser cadence, and either delivers or ages the row into
    # `dead=true` after the retention window. See
    # `webhooks/backlog_drainer.py`.
    webhook_backlog_enabled: bool = Field(
        default=True,
        description=(
            "Master switch for the durable backlog + drainer. When True "
            "(the default), envelopes the dispatcher fails to deliver "
            "in-loop are persisted to `webhook_delivery_backlog` and a "
            "background drainer keeps retrying them on a coarser cadence. "
            "When False, failed HTTP delivery remains pending in Kafka "
            "without offset ACK; disabling backlog never permits a drop."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Disabling removes the durable SQL fallback. Backend "
                "outages then retain the unresolved Kafka batch and block "
                "further polling until delivery succeeds; leave True in "
                "production."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    webhook_backlog_poll_seconds: int = Field(
        default=30,
        ge=1,
        le=3600,
        description=(
            "How often the drainer polls the backlog table for rows "
            "whose `next_attempt_at` has arrived. Also the sleep cadence "
            "when the previous poll returned nothing."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Lower = faster recovery once the backend comes back "
                "(bounded by this interval); higher = fewer idle-time "
                "queries against Postgres. 30 s is a comfortable balance."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    webhook_backlog_batch_size: int = Field(
        default=50,
        ge=1,
        le=1000,
        description=(
            "Maximum rows the drainer pulls in one poll cycle. Prevents "
            "a huge accumulated backlog from producing an unbounded "
            "burst of concurrent HTTP requests."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Larger = faster catch-up after a long outage; smaller = "
                "gentler on the backend. Concurrency is also capped by "
                "`webhook_backlog_max_concurrency` regardless of this."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    webhook_backlog_max_concurrency: int = Field(
        default=8,
        ge=1,
        le=64,
        description=(
            "Maximum in-flight webhook POSTs the drainer allows at "
            "once, per gateway process. Bounded via an asyncio "
            "semaphore inside the drain loop."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Higher = faster drain but more concurrent load on the "
                "customer's backend. 8 is safe against most backend "
                "connection pools."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    webhook_backlog_retention_hours: int = Field(
        default=168,
        ge=1,
        le=8760,
        description=(
            "How long a backlog row keeps getting retried before the "
            "drainer flips it to `dead=true`. Default is 7 days — "
            "matches Kafka's default retention so a customer who cares "
            "about not-lost events can still recover from the durable "
            "log for that window."
        ),
        json_schema_extra={
            "category": "webhooks",
            "impact": (
                "Longer = more forgiving of prolonged backend outages "
                "but grows the table. `webhook_backlog_deadletter_total` "
                "counts rows that hit this cap — alerting on any "
                "increment is the way to catch real data loss."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Metrics (Phase 4 / E4-1) ---------------------------------------
    metrics_enabled: bool = Field(
        default=True,
        description=(
            "Master switch for the Prometheus metrics server. True in "
            "production and local dev. Unit tests flip this to False "
            "via an autouse fixture so a `pytest -k something` invocation "
            "doesn't try to bind 9100 once per test process."
        ),
        json_schema_extra={
            "category": "metrics",
            "impact": (
                "False removes the /metrics endpoint entirely. "
                "Counters/histograms still increment in-process — they "
                "just become unscrapeable, so no operational signal."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    metrics_host: str = Field(
        default="0.0.0.0",
        description=(
            "Bind address for the Prometheus scrape server. Default "
            "`0.0.0.0` so a sidecar Prometheus scraper inside the same "
            "k8s namespace can reach it."
        ),
        json_schema_extra={
            "category": "metrics",
            "impact": (
                "Restrict to `127.0.0.1` if scraping happens inside the "
                "same pod (sidecar pattern). In production we expose to "
                "the cluster network; the port is not in the public "
                "ingress."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    metrics_port: int = Field(
        default=9100,
        ge=1,
        le=65535,
        description=(
            "Scrape port. 9100 by convention (canonically `node_exporter`'s "
            "port — we own the gateway port in our deployment). Compose "
            "publishes this and Prometheus' ServiceMonitor in k8s targets "
            "the same."
        ),
        json_schema_extra={
            "category": "metrics",
            "impact": (
                "Changing this requires updating compose `ports:`, the "
                "Helm chart's Service, and the ServiceMonitor selector. "
                "The default is fine in 99% of environments."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    metrics_path: str = Field(
        default="/metrics",
        description=(
            "Path the scrape endpoint serves on. Lets ops mount it at "
            "`/internal/metrics` behind a path-based proxy without a "
            "code change. Path is matched exactly; trailing slashes are "
            "not normalised."
        ),
        json_schema_extra={
            "category": "metrics",
            "impact": "Cosmetic + access-control via reverse-proxy rules.",
            "secret": False,
            "stability": "tunable",
        },
    )
    metrics_include_python_collectors: bool = Field(
        default=True,
        description=(
            "Whether prometheus_client's default GC / process / platform "
            "collectors stay registered. They emit ~12 series an operator "
            "rarely needs (`python_gc_objects_collected_total`, "
            "`process_resident_memory_bytes`, etc.). Set False to trim "
            "them in resource-tight environments. Most fleets keep True "
            "— they're free and they catch GC stalls."
        ),
        json_schema_extra={
            "category": "metrics",
            "impact": (
                "False removes `python_*` and `process_*` series from "
                "the scrape output. No instrumentation we own depends on "
                "them; Grafana dashboards built off our `eveys_ocpp_*` "
                "namespace are unaffected."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Tracing (Phase 4 / E4-3) ---------------------------------------
    tracing_enabled: bool = Field(
        default=False,
        description=(
            "Master switch for OpenTelemetry tracing. Default False — "
            "tracing is opt-in because most environments don't have an "
            "OTLP collector listening, and a tracer with a misconfigured "
            "exporter quietly buffers spans until OOM. Flip to True only "
            "when `tracing_otlp_endpoint` points at a real collector."
        ),
        json_schema_extra={
            "category": "tracing",
            "impact": (
                "False keeps the global `NoOpTracerProvider` — every "
                "`tracer.start_as_current_span(...)` is a few-ns no-op. "
                "True activates the SDK; spans flow to the configured "
                "OTLP endpoint."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    tracing_otlp_endpoint: str = Field(
        default="http://localhost:4317",
        description=(
            "OTLP/gRPC endpoint for span export. Standard collector port "
            "is 4317 (gRPC) and 4318 (HTTP); we use gRPC. Honoured only "
            "when `tracing_enabled=True`. The dotted-default makes it "
            "obvious this isn't yet pointing at a real collector."
        ),
        json_schema_extra={
            "category": "tracing",
            "impact": (
                "Pointing at an unreachable endpoint silently buffers "
                "spans (the OTLP exporter retries with backoff). The SDK "
                "logs export failures at WARNING — watch for "
                "`Failed to export batch` in stderr at boot."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    tracing_sample_rate: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description=(
            "Head-based sample rate in `[0.0, 1.0]`. 1.0 traces every "
            "request — fine in dev. In production set this to "
            "0.01-0.1 unless your collector is sized for full-rate."
        ),
        json_schema_extra={
            "category": "tracing",
            "impact": (
                "Lowering this drops spans uniformly across all "
                "operations. Errors are *not* preferentially kept (no "
                "tail-based sampling at the SDK layer); use a collector-"
                "side tail sampler if you need that."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    tracing_service_name: str = Field(
        default="eveys-ocpp",
        description=(
            "`service.name` resource attribute attached to every span. "
            "Identifies this service in the trace UI; default matches "
            "the python package name. Multiple replicas of the same "
            "service share this — `service.instance.id` (auto-set from "
            "`pod_id`) discriminates between replicas."
        ),
        json_schema_extra={
            "category": "tracing",
            "impact": (
                "Changing this re-bins all spans under a new service in "
                "your trace backend; existing saved searches break. "
                "Treat as fixed once a deployment is live."
            ),
            "secret": False,
            "stability": "structural",
        },
    )

    # ---- Sentry (Phase 4 / E4-4) ----------------------------------------
    sentry_dsn: SecretStr = Field(
        default=SecretStr(""),
        description=(
            "Sentry DSN for error tracking. Empty disables the SDK "
            "entirely (no init, no transport, no monkey-patches) so "
            "the gateway behaves identically to a Sentry-free build. "
            "Set in production to capture unhandled exceptions and "
            "structured `error`-level logs. Stored as `SecretStr` "
            "(E5-7) — the public key embedded in the DSN is enough "
            "to ingest events on a project's behalf, so treat it as "
            "secret regardless of Sentry's own threat model."
        ),
        json_schema_extra={
            "category": "sentry",
            "impact": (
                "Empty → Sentry is a hard no-op. Non-empty → SDK boots "
                "at startup; any later DSN typo surfaces as a "
                "`Bad DSN` log line on stderr (the SDK refuses to "
                "init silently)."
            ),
            "secret": True,
            "stability": "structural",
        },
    )
    sentry_environment: str = Field(
        default="development",
        description=(
            "`environment` tag attached to every Sentry event. "
            "Conventionally `production`, `staging`, `development`. "
            "Sentry alert rules and saved searches typically pivot "
            "on this — keep it stable per deployment."
        ),
        json_schema_extra={
            "category": "sentry",
            "impact": (
                "Changing splits the Sentry issue stream — the same "
                "exception on the same release line appears as two "
                "issues if `environment` differs."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    sentry_release: str = Field(
        default="",
        description=(
            "`release` tag attached to every Sentry event. Empty "
            "lets the gateway default to the package `__version__` "
            "at boot. Override only when CI injects a richer label "
            "(commit SHA, deploy id)."
        ),
        json_schema_extra={
            "category": "sentry",
            "impact": (
                "Drives Sentry's regression detection — an issue marked "
                "resolved in release X reopens automatically when "
                "release Y emits the same fingerprint."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    sentry_traces_sample_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description=(
            "Sentry performance / tracing sample rate. Default 0.0 — "
            "OTel (E4-3) owns tracing; Sentry's job here is errors only. "
            "Setting > 0 doubles the tracing instrumentation cost and "
            "fragments traces across two backends; only flip if you "
            "specifically want Sentry's `Performance` view."
        ),
        json_schema_extra={
            "category": "sentry",
            "impact": (
                "Above 0 → Sentry SDK monkey-patches httpx / fastapi / "
                "asyncio to record spans. May overlap with OTel's "
                "instrumentation depending on import order."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    sentry_profiles_sample_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description=(
            "Sentry profiling sample rate. Default 0.0 (off). Profiling "
            "samples Python frames at ~100 Hz per traced transaction; "
            "ignored unless `sentry_traces_sample_rate > 0` since "
            "profiling attaches to traces."
        ),
        json_schema_extra={
            "category": "sentry",
            "impact": (
                "Above 0 → SIGPROF-driven sampler runs; ~3-5% steady-"
                "state CPU overhead on traced requests. Only useful "
                "when chasing per-frame latency."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Graceful shutdown ----------------------------------------------
    shutdown_drain_enabled: bool = Field(
        default=True,
        description=(
            "When True, SIGTERM/SIGINT trigger a drain phase before the "
            "TaskGroup is cancelled: `/api/v1/ready` flips to 503, the "
            "load balancer's readiness probe fails, and new WS upgrades "
            "stop being routed here. When False, signals cancel the "
            "TaskGroup immediately (legacy behaviour)."
        ),
        json_schema_extra={
            "category": "shutdown",
            "impact": (
                "Disable only as an emergency kill-switch. Without drain, "
                "rolling deploys cause brief connection-refused windows "
                "until the LB notices the pod is gone."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    shutdown_readiness_propagation_seconds: float = Field(
        default=10.0,
        ge=0.0,
        le=120.0,
        description=(
            "Wall time the gateway holds between flipping `/ready` to 503 "
            "and beginning real teardown. Must be >= the load balancer's "
            "readiness probe interval x failure threshold so the LB has "
            "time to remove this pod from rotation before connections "
            "actually drop."
        ),
        json_schema_extra={
            "category": "shutdown",
            "impact": (
                "Too low → LB still sends new connections to a draining "
                "pod (chargers see refusals). Too high → slow rolling "
                "deploys. 10 s suits a 3 s/2-failure k8s probe."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    shutdown_grace_period_seconds: float = Field(
        default=25.0,
        ge=1.0,
        le=300.0,
        description=(
            "Hard upper bound on the whole drain → teardown sequence. "
            "After this, the TaskGroup is cancelled even if drain hasn't "
            "fully completed. Set the k8s `terminationGracePeriodSeconds` "
            "to this value plus a small buffer (e.g. +5 s) so kubelet's "
            "SIGKILL doesn't beat the gateway's own clean exit."
        ),
        json_schema_extra={
            "category": "shutdown",
            "impact": (
                "Bounds worst-case shutdown latency. Must exceed "
                "`shutdown_readiness_propagation_seconds` with margin for "
                "TaskGroup teardown (bus stop, redis aclose, span flush)."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- Per-charger rate limit (E5-3) ----------------------------------
    ws_rate_limit_enabled: bool = Field(
        default=True,
        description=(
            "Per-charger inbound-CALL rate limiter (E5-3). When True, each "
            "charger's CALLs are checked against a Redis-backed token "
            "bucket; overrun drops the message silently and bumps "
            "`eveys_ocpp_rate_limit_throttled_total{action}`. Kill-switch "
            "for emergencies; on a Redis blip the limiter already fails "
            "open, so flipping this to False should rarely be needed."
        ),
        json_schema_extra={
            "category": "ws_server",
            "impact": (
                "Disabling removes the per-charger DoS protection — a "
                "single misbehaving charger can saturate handler / "
                "Postgres / Kafka work for the whole pod."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ws_rate_limit_capacity: int = Field(
        default=30,
        ge=1,
        le=10_000,
        description=(
            "Token-bucket capacity per charger — the burst allowance. "
            "First N CALLs in a quiet period all pass through; refill "
            "tops the bucket up over time. Default 30 absorbs reconnect "
            "bursts (BootNotification + StatusNotifications) without "
            "throttling normal chargers."
        ),
        json_schema_extra={
            "category": "ws_server",
            "impact": (
                "Lower → tighter burst tolerance, more throttles on "
                "reconnect storms. Higher → larger spike a single "
                "charger can land on us before the cap kicks in."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ws_rate_limit_refill_per_second: float = Field(
        default=1.0,
        gt=0.0,
        le=1_000.0,
        description=(
            "Token-bucket refill rate per charger (tokens per second). "
            "Default 1.0 = sustained 60 CALLs/min, well above any normal "
            "OCPP 1.6 charger's steady-state traffic. Pair with the "
            "capacity field: bucket caps at `ws_rate_limit_capacity`."
        ),
        json_schema_extra={
            "category": "ws_server",
            "impact": (
                "Lower → tighter steady-state cap. Higher → looser "
                "(closer to no-limit). Don't set above ~10 unless a "
                "specific vendor's traffic profile is documented to "
                "exceed 600 CALLs/min."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )

    # ---- mTLS for the Envoy → gateway leg (E5-5) ------------------------
    ws_mtls_enabled: bool = Field(
        default=False,
        description=(
            "When True, the WS server requires client TLS authentication "
            "(`ssl.CERT_REQUIRED`) on inbound connections. The peer must "
            "present a certificate signed by the CA at `ws_mtls_ca_path`. "
            "Used in production to authenticate the Envoy → gateway leg "
            "(E5-5, ADR-0011); off in compose dev because charger sims "
            "don't carry certs."
        ),
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Enabling without setting cert / key / ca paths fails "
                "loud at boot. Disabling in production drops the in-"
                "cluster authentication boundary — the WS server then "
                "trusts whatever can reach `:9000`."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    ws_mtls_cert_path: str = Field(
        default="",
        description=(
            "Filesystem path to the gateway's server certificate (PEM). "
            "Loaded into the WS server's `SSLContext` when "
            "`ws_mtls_enabled=True`. In k8s the operator mounts this "
            "from a TLS Secret via the Helm chart."
        ),
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Wrong path → boot fails with `FileNotFoundError`. The "
                "cert is the gateway's own identity to Envoy."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    ws_mtls_key_path: str = Field(
        default="",
        description=(
            "Filesystem path to the gateway's server private key (PEM). "
            "Loaded with `ws_mtls_cert_path` into the `SSLContext`."
        ),
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Path leak isn't a secret leak — the file at the path "
                "is. File permissions on the mount are the operator's "
                "concern; the gateway just `open()`s it once at boot."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    ws_mtls_ca_path: str = Field(
        default="",
        description=(
            "Filesystem path to the CA bundle (PEM) used to verify the "
            "client cert Envoy presents on each upstream connection. "
            "Anything signed by this CA is trusted; rotate the bundle "
            "to revoke."
        ),
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Trust anchor for the Envoy-side identity. A widened "
                "CA (e.g. a public root) effectively disables the "
                "auth boundary. Mount it as a tightly-scoped private "
                "CA, not a public one."
            ),
            "secret": False,
            "stability": "structural",
        },
    )
    pending_authorization_ttl_seconds: int = Field(
        default=3600,
        description=(
            "Time (in seconds) a first-seen device can sit on the "
            "pending-authorization list before it auto-expires. The "
            "pending record lives in Redis under `cp:pending:{cp_id}`. "
            "The TTL is anchored at `first_seen_at` and is NOT refreshed "
            "by reconnects — a chatty charger can't keep the row alive "
            "past this ceiling. The operator has up to this long to "
            "post `/authorizations/{cp_id}/authorize`; after that the "
            "row is gone and the next upgrade starts a fresh one. Note "
            "that the pending WS itself has a much shorter TTL (see "
            "`pending_ws_ttl_seconds`) — a device can be pending for "
            "an hour but its WS gets force-closed after one minute; "
            "the charger reconnects and the pending row is still there."
        ),
        ge=60,
        le=86400,
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Too short and a slow operator misses the window; too "
                "long and forgotten pending rows crowd the operator view. "
                "3600 s (the default) matches the operator SLA in the "
                "device-authorization design."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    pending_ws_ttl_seconds: int = Field(
        default=60,
        description=(
            "How long (in seconds) a pending device's WS is held open "
            "before the gateway force-closes it. Distinct from "
            "`pending_authorization_ttl_seconds` (which bounds the row "
            "in Redis, defaulting to 1 h) — a pending WS shouldn't "
            "squat that long. On force-close the Redis pending row is "
            "NOT deleted, so the operator still has the remaining "
            "authorization window; the next reconnect starts a new "
            "one-minute pending WS with the same Redis row underneath. "
            "During the pending WS window the BootNotification response "
            "is Pending with this value as interval and Boot metadata is "
            "cached into Redis; every other inbound OCPP CALL returns "
            "CALLERROR."
        ),
        ge=30,
        le=3600,
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Longer means more RAM per pending WS (an idle socket "
                "+ a task) and a larger DoS surface; shorter means the "
                "charger reconnects more often, which counts against "
                "the IP rate limit for unknown cp_ids. 60 s is the "
                "documented default — just enough for one BootNotification "
                "round-trip so an operator sees vendor/model/firmware "
                "in the pending queue."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    auto_authorize_backend_devices: bool = Field(
        default=False,
        description=(
            "When a device that is not authorized here connects, ask the "
            "backend (`/charge-points/register`) first. A device the backend "
            "answers `Accepted` for is authorized without an operator; any "
            "other answer, or an unreachable backend, leaves it on the "
            "pending queue and the next reconnect asks again."
        ),
        json_schema_extra={
            "category": "auth",
            "impact": (
                "On: adding a device in the backend is enough for it to join "
                "the fleet, and `revoke` only holds while the backend does "
                "not accept the device. Off: every new device waits for an "
                "operator."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ip_rate_limit_requests_per_minute: int = Field(
        default=100,
        description=(
            "WS-upgrade requests per minute allowed from a single source "
            "IP before that IP is banned. Counted in Redis under "
            "`ws:ip:count:{ip}` (60 s TTL); on overrun a ban key "
            "`ws:ip:block:{ip}` is set with `ip_rate_limit_block_seconds` "
            "TTL and every WS upgrade from that IP returns 429 until it "
            "expires. Only WS upgrades count — REST admin traffic is "
            "unaffected."
        ),
        ge=1,
        le=100_000,
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Bounds how noisy a single IP can be at the WS edge. Too "
                "low and a legitimate NAT'd fleet trips the ban; too high "
                "and a scanner or misconfigured charger keeps hammering "
                "unnoticed. 100/min is the documented default."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ip_rate_limit_block_seconds: int = Field(
        default=3600,
        description=(
            "How long (in seconds) a source IP stays banned after "
            "tripping the WS-upgrade rate limit. Enforced by the "
            "`ws:ip:block:{ip}` key's TTL in Redis; the ban clears "
            "automatically at expiry."
        ),
        ge=60,
        le=86400,
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Longer bans deter persistent abuse; shorter bans "
                "recover faster from a false positive. 3600 s pairs with "
                "the pending TTL so a banned IP doesn't leave a dangling "
                "pending row after."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )
    ws_basic_auth_required: bool = Field(
        default=False,
        description=(
            "WS-edge Basic Auth (E5-6) is always *attempted* — every "
            "upgrade is checked against `charge_point_credentials`. "
            "This flag controls behaviour for chargers that have **no "
            "credential row** yet: when False (default) those chargers "
            "are accepted, which lets a fleet migrate gradually; when "
            "True the upgrade is rejected with 401 and the operator "
            "must provision a credential before the charger connects."
        ),
        json_schema_extra={
            "category": "auth",
            "impact": (
                "Production sets True so an unprovisioned charger can't "
                "sneak through. Dev / compose stays False so the "
                "simulator (which doesn't carry creds) keeps working."
            ),
            "secret": False,
            "stability": "tunable",
        },
    )


def get_settings() -> Settings:
    """Build a fresh `Settings` from the current environment.

    No caching — call sites that need a stable reference should hold the
    returned instance themselves. This makes per-test overrides via
    `monkeypatch.setenv` reliable.
    """
    return Settings()
