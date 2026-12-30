"""asyncpg implementation of LedgerRepo for Neon / PostgreSQL."""

import json
from decimal import Decimal
from typing import Any

import asyncpg

from app.domain.models import DomainError

RECLAIM_STALE_SQL = """
UPDATE outbox_events
SET status = 'PENDING', updated_at = NOW()
WHERE status = 'IN_PROGRESS'
  AND updated_at < NOW() - INTERVAL '30 seconds';
"""

CLAIM_BATCH_SQL = """
WITH claimed AS (
    SELECT event_id
    FROM outbox_events
    WHERE status = 'PENDING' AND next_retry_at <= NOW()
    ORDER BY next_retry_at ASC, created_at ASC
    LIMIT 10
    FOR UPDATE SKIP LOCKED
)
UPDATE outbox_events o
SET status = 'IN_PROGRESS', updated_at = NOW()
FROM claimed
WHERE o.event_id = claimed.event_id
RETURNING o.event_id, o.tx_id, o.trace_id, o.payload, o.retry_count;
"""


class NeonLedgerRepo:
    """Raw asyncpg ledger repository compatible with Neon PgBouncer pooling."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    @classmethod
    async def create(cls, dsn: str) -> "NeonLedgerRepo":
        pool = await asyncpg.create_pool(
            dsn=dsn,
            min_size=1,
            max_size=5,
            command_timeout=15.0,
            statement_cache_size=0,  # Required for Neon PgBouncer transaction pooling
        )
        return cls(pool)

    async def commit_settlement(
        self,
        *,
        tx_id: str,
        trace_id: str,
        idempotency_key: str,
        from_account: str,
        to_account: str,
        amount: Decimal,
        merchant_id: str = "TCS_BANCS_HUB",
        bank_id: str = "IOB",
        source_bank: str = "IOB",
        destination_bank: str = "IOB",
        transfer_type: str = "INTRA_BANK",
    ) -> dict[str, Any]:
        """Atomically reserve funds, log transaction, and emit outbox event."""
        amount_str = str(amount)
        estimated_sla_ms = 120 if transfer_type == "INTRA_BANK" else 450
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                try:
                    await conn.execute(
                        """
                        INSERT INTO transactions (
                            tx_id,
                            idempotency_key,
                            trace_id,
                            from_account,
                            to_account,
                            merchant_id,
                            bank_id,
                            source_bank,
                            destination_bank,
                            transfer_type,
                            amount,
                            status
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'PROCESSING')
                        """,
                        tx_id,
                        idempotency_key,
                        trace_id,
                        from_account,
                        to_account,
                        merchant_id,
                        bank_id,
                        source_bank,
                        destination_bank,
                        transfer_type,
                        amount,
                    )
                except asyncpg.UniqueViolationError:
                    raise DomainError("Request currently in progress", status_code=409)
                except asyncpg.ForeignKeyViolationError:
                    raise DomainError("Account not found", status_code=404)

                # Lock both accounts in deterministic alphabetical order to prevent deadlocks.
                # FOR NO KEY UPDATE avoids FK lock-upgrade deadlocks against INSERT above.
                account_ids = sorted([from_account, to_account])
                rows = await conn.fetch(
                    """
                    SELECT account_id, balance
                    FROM accounts
                    WHERE account_id = ANY($1)
                    ORDER BY account_id ASC
                    FOR NO KEY UPDATE
                    """,
                    account_ids,
                )

                accounts = {row["account_id"]: row["balance"] for row in rows}
                if from_account not in accounts or to_account not in accounts:
                    missing = [acc for acc in account_ids if acc not in accounts]
                    raise DomainError(
                        f"Account not found: {', '.join(missing)}", status_code=404
                    )

                if accounts[from_account] < amount:
                    raise DomainError("Insufficient funds", status_code=422)

                await conn.execute(
                    """
                    UPDATE accounts
                    SET balance = balance - $1, updated_at = NOW()
                    WHERE account_id = $2
                    """,
                    amount,
                    from_account,
                )
                await conn.execute(
                    """
                    UPDATE accounts
                    SET balance = balance + $1, updated_at = NOW()
                    WHERE account_id = $2
                    """,
                    amount,
                    to_account,
                )

                response_dict = {
                    "tx_id": tx_id,
                    "trace_id": trace_id,
                    "idempotency_key": idempotency_key,
                    "status": "ACCEPTED",
                    "from_account": from_account,
                    "to_account": to_account,
                    "merchant_id": merchant_id,
                    "bank_id": bank_id,
                    "source_bank": source_bank,
                    "destination_bank": destination_bank,
                    "transfer_type": transfer_type,
                    "estimated_sla_ms": estimated_sla_ms,
                    "amount": amount_str,
                }
                json_response = json.dumps(response_dict)

                await conn.execute(
                    """
                    UPDATE transactions
                    SET status = 'ACCEPTED', response_payload = $1::jsonb
                    WHERE tx_id = $2
                    """,
                    json_response,
                    tx_id,
                )
                event_id = await conn.fetchval(
                    """
                    INSERT INTO outbox_events (
                        tx_id, trace_id, merchant_id, bank_id,
                        source_bank, destination_bank, transfer_type,
                        payload, status
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, 'PENDING')
                    RETURNING event_id
                    """,
                    tx_id,
                    trace_id,
                    merchant_id,
                    bank_id,
                    source_bank,
                    destination_bank,
                    transfer_type,
                    json_response,
                )
                response_dict["event_id"] = str(event_id)
        return response_dict

    async def replay_dlq_event(self, event_id: Any) -> dict[str, str]:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    SELECT event_id, tx_id, trace_id, status
                    FROM outbox_events
                    WHERE event_id = $1
                    FOR UPDATE
                    """,
                    event_id,
                )
                if row is None:
                    raise DomainError("Outbox event not found", status_code=404)
                if row["status"] != "DEAD_LETTER":
                    raise DomainError(
                        f"Event must be in DEAD_LETTER status to replay (current: {row['status']})",
                        status_code=409,
                    )
                await conn.execute(
                    """
                    UPDATE outbox_events
                    SET status = 'PENDING',
                        retry_count = 0,
                        next_retry_at = NOW(),
                        last_error = NULL,
                        updated_at = NOW()
                    WHERE event_id = $1
                    """,
                    event_id,
                )

        return {
            "event_id": str(event_id),
            "tx_id": str(row["tx_id"]),
            "trace_id": row["trace_id"],
            "action": "REPLAY",
            "outbox_status": "PENDING",
        }

    async def refund_dlq_event(self, event_id: Any) -> dict[str, str]:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                event_row = await conn.fetchrow(
                    """
                    SELECT event_id, tx_id, trace_id, status
                    FROM outbox_events
                    WHERE event_id = $1
                    FOR UPDATE
                    """,
                    event_id,
                )
                if event_row is None:
                    raise DomainError("Outbox event not found", status_code=404)
                if event_row["status"] != "DEAD_LETTER":
                    raise DomainError(
                        f"Event must be in DEAD_LETTER status to refund (current: {event_row['status']})",
                        status_code=409,
                    )

                tx_row = await conn.fetchrow(
                    """
                    SELECT tx_id, from_account, to_account, amount, status
                    FROM transactions
                    WHERE tx_id = $1
                    FOR UPDATE
                    """,
                    event_row["tx_id"],
                )
                if tx_row is None:
                    raise DomainError("Parent transaction not found", status_code=404)
                if tx_row["status"] != "ACCEPTED":
                    raise DomainError(
                        f"Transaction must be in ACCEPTED status to refund (current: {tx_row['status']})",
                        status_code=409,
                    )

                from_account = tx_row["from_account"]
                to_account = tx_row["to_account"]
                amount: Decimal = tx_row["amount"]

                account_ids = sorted([from_account, to_account])
                await conn.fetch(
                    """
                    SELECT account_id
                    FROM accounts
                    WHERE account_id = ANY($1)
                    ORDER BY account_id ASC
                    FOR NO KEY UPDATE
                    """,
                    account_ids,
                )
                await conn.execute(
                    """
                    UPDATE accounts
                    SET balance = balance + $1, updated_at = NOW()
                    WHERE account_id = $2
                    """,
                    amount,
                    from_account,
                )
                await conn.execute(
                    """
                    UPDATE accounts
                    SET balance = balance - $1, updated_at = NOW()
                    WHERE account_id = $2
                    """,
                    amount,
                    to_account,
                )
                await conn.execute(
                    "UPDATE transactions SET status = 'REVERSED' WHERE tx_id = $1",
                    event_row["tx_id"],
                )
                await conn.execute(
                    "UPDATE outbox_events SET status = 'REFUNDED', updated_at = NOW() WHERE event_id = $1",
                    event_id,
                )

        return {
            "event_id": str(event_id),
            "tx_id": str(event_row["tx_id"]),
            "trace_id": event_row["trace_id"],
            "action": "REFUND",
            "tx_status": "REVERSED",
            "outbox_status": "REFUNDED",
            "refund_amount": str(amount.quantize(Decimal("0.01"))),
        }

    async def reclaim_stale_events(self) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(RECLAIM_STALE_SQL)

    async def claim_pending_batch(self) -> list[dict[str, Any]]:
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(CLAIM_BATCH_SQL)
        return [dict(r) for r in rows]

    async def fetch_event_for_publish(self, event_id: Any) -> dict[str, Any] | None:
        """Fetch an outbox event payload for publishing (e.g., on DLQ replay)."""
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT event_id, payload FROM outbox_events WHERE event_id = $1",
                event_id,
            )
        if row is None:
            return None
        raw_p = row["payload"]
        p_dict = json.loads(raw_p) if isinstance(raw_p, str) else dict(raw_p)
        p_dict["event_id"] = str(row["event_id"])
        return p_dict

    async def mark_event_settled(self, event_id: Any) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                "UPDATE outbox_events SET status = 'SETTLED', updated_at = NOW() WHERE event_id = $1",
                event_id,
            )

    async def schedule_event_retry(
        self, event_id: Any, delay_seconds: float, error_message: str
    ) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE outbox_events
                SET status = 'PENDING',
                    retry_count = retry_count + 1,
                    next_retry_at = NOW() + ($1 * INTERVAL '1 second'),
                    last_error = $2,
                    updated_at = NOW()
                WHERE event_id = $3
                """,
                delay_seconds,
                error_message,
                event_id,
            )

    async def mark_event_dead_letter(self, event_id: Any, error_message: str) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE outbox_events
                SET status = 'DEAD_LETTER',
                    last_error = $1,
                    updated_at = NOW()
                WHERE event_id = $2
                """,
                error_message,
                event_id,
            )

    async def fetch_untriaged_dlq(self) -> list[dict[str, Any]]:
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT event_id, tx_id, trace_id, payload, last_error, retry_count
                FROM outbox_events
                WHERE status = 'DEAD_LETTER' AND ai_triage_summary IS NULL
                ORDER BY created_at ASC
                """
            )
        return [dict(r) for r in rows]

    async def save_triage_summary(self, event_id: Any, summary_json: str) -> None:
        async with self._pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE outbox_events
                SET ai_triage_summary = $1::jsonb, updated_at = NOW()
                WHERE event_id = $2
                """,
                summary_json,
                event_id,
            )

    async def fetch_dashboard_snapshot(self) -> dict[str, Any]:
        """Fetch live ledger counts, M:N topology, bank matrix, and DLQ rows."""
        async with self._pool.acquire() as conn:
            tx_rows = await conn.fetch(
                "SELECT status, COUNT(*) AS cnt FROM transactions GROUP BY status"
            )
            outbox_rows = await conn.fetch(
                "SELECT status, COUNT(*) AS cnt FROM outbox_events GROUP BY status"
            )
            acct_rows = await conn.fetch(
                "SELECT account_id, balance FROM accounts WHERE account_id = ANY($1)",
                ["ACC_MERCHANT_01", "ACC_VENDOR_99"],
            )
            dlq_rows = await conn.fetch(
                """
                SELECT event_id, tx_id, trace_id, merchant_id, bank_id,
                       source_bank, destination_bank, transfer_type,
                       payload, last_error, retry_count, ai_triage_summary
                FROM outbox_events
                WHERE status = 'DEAD_LETTER'
                ORDER BY created_at DESC
                LIMIT 25
                """
            )
            client_rows = await conn.fetch(
                "SELECT merchant_id, name, code, sector, status FROM merchants ORDER BY merchant_id"
            )
            route_rows = await conn.fetch(
                """
                SELECT route_id, merchant_id, bank_id, priority, is_active
                FROM merchant_bank_routes
                WHERE is_active = TRUE
                ORDER BY merchant_id, priority
                """
            )
            bank_rows = await conn.fetch(
                """
                SELECT
                    b.bank_id,
                    b.name,
                    b.ifsc_prefix,
                    b.health_mode,
                    b.sla_ms,
                    COUNT(DISTINCT r.merchant_id) AS connected_clients,
                    COALESCE((
                        SELECT SUM(t.amount)
                        FROM transactions t
                        JOIN outbox_events o ON t.tx_id = o.tx_id
                        WHERE o.bank_id = b.bank_id AND o.status = 'SETTLED'
                    ), 0) AS settled_volume,
                    COALESCE((
                        SELECT COUNT(*)
                        FROM outbox_events o
                        WHERE o.bank_id = b.bank_id AND o.status = 'SETTLED'
                    ), 0) AS settled_count,
                    COALESCE((
                        SELECT COUNT(*)
                        FROM outbox_events o
                        WHERE o.bank_id = b.bank_id AND o.status = 'DEAD_LETTER'
                    ), 0) AS dlq_count,
                    COALESCE((
                        SELECT COUNT(*)
                        FROM outbox_events o
                        WHERE o.bank_id = b.bank_id
                    ), 0) AS total_bank_events
                FROM partner_banks b
                LEFT JOIN merchant_bank_routes r
                    ON r.bank_id = b.bank_id AND r.is_active = TRUE
                GROUP BY b.bank_id, b.name, b.ifsc_prefix, b.health_mode, b.sla_ms
                ORDER BY b.bank_id
                """
            )
            merchant_agg_rows = await conn.fetch(
                """
                SELECT
                    m.merchant_id,
                    m.name,
                    m.code,
                    m.sector,
                    m.status,
                    COALESCE((
                        SELECT COUNT(*)
                        FROM transactions t
                        WHERE t.merchant_id = m.merchant_id
                    ), 0) AS total_tx_count,
                    COALESCE((
                        SELECT SUM(t.amount)
                        FROM transactions t
                        JOIN outbox_events o ON t.tx_id = o.tx_id
                        WHERE t.merchant_id = m.merchant_id AND o.status = 'SETTLED'
                    ), 0) AS settled_amount,
                    COALESCE((
                        SELECT SUM(t.amount)
                        FROM transactions t
                        JOIN outbox_events o ON t.tx_id = o.tx_id
                        WHERE t.merchant_id = m.merchant_id
                          AND o.status IN ('PENDING', 'IN_PROGRESS', 'DEAD_LETTER')
                    ), 0) AS pending_or_dlq_amount
                FROM merchants m
                ORDER BY m.merchant_id
                """
            )
            recent_tx_rows = await conn.fetch(
                """
                SELECT
                    t.trace_id,
                    t.merchant_id,
                    t.bank_id,
                    t.source_bank,
                    t.destination_bank,
                    t.transfer_type,
                    t.amount,
                    t.status AS tx_status,
                    o.status AS outbox_status,
                    t.created_at
                FROM transactions t
                LEFT JOIN outbox_events o ON t.tx_id = o.tx_id
                ORDER BY t.created_at DESC
                LIMIT 50
                """
            )
        return {
            "tx_rows": [dict(r) for r in tx_rows],
            "outbox_rows": [dict(r) for r in outbox_rows],
            "acct_rows": [dict(r) for r in acct_rows],
            "dlq_rows": [dict(r) for r in dlq_rows],
            "client_rows": [dict(r) for r in client_rows],
            "route_rows": [dict(r) for r in route_rows],
            "bank_rows": [dict(r) for r in bank_rows],
            "merchant_agg_rows": [dict(r) for r in merchant_agg_rows],
            "recent_tx_rows": [dict(r) for r in recent_tx_rows],
        }

    async def set_bank_health_mode(self, bank_id: str, mode: str) -> None:
        """Persist per-bank simulator health mode in partner_banks."""
        async with self._pool.acquire() as conn:
            await conn.execute(
                "UPDATE partner_banks SET health_mode = $1 WHERE bank_id = $2",
                mode,
                bank_id.upper(),
            )

    async def get_bank_health_mode(self, bank_id: str) -> str:
        """Read persisted per-bank simulator health mode."""
        async with self._pool.acquire() as conn:
            val = await conn.fetchval(
                "SELECT health_mode FROM partner_banks WHERE bank_id = $1",
                bank_id.upper(),
            )
        return str(val) if val else "healthy"

    async def close(self) -> None:
        await self._pool.close()
