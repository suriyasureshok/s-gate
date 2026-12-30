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
    ) -> dict[str, Any]:
        amount_str = str(amount)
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
                            amount,
                            status
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, 'PROCESSING')
                        """,
                        tx_id,
                        idempotency_key,
                        trace_id,
                        from_account,
                        to_account,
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
                await conn.execute(
                    """
                    INSERT INTO outbox_events (tx_id, trace_id, payload, status)
                    VALUES ($1, $2, $3::jsonb, 'PENDING')
                    """,
                    tx_id,
                    trace_id,
                    json_response,
                )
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
                SELECT event_id, tx_id, trace_id, payload, last_error, retry_count, ai_triage_summary
                FROM outbox_events
                WHERE status = 'DEAD_LETTER'
                ORDER BY created_at DESC
                LIMIT 25
                """
            )
        return {
            "tx_rows": [dict(r) for r in tx_rows],
            "outbox_rows": [dict(r) for r in outbox_rows],
            "acct_rows": [dict(r) for r in acct_rows],
            "dlq_rows": [dict(r) for r in dlq_rows],
        }

    async def close(self) -> None:
        await self._pool.close()
