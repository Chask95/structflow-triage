"""SQLite WAL-mode repository for idempotent triage records, DLQ items, and run telemetry."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

from structflow_triage.schemas import (
    BatchSummary,
    DeadLetterItem,
    FailureStage,
    RawIncident,
    TelemetrySummary,
    TriageRecord,
)


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


class TriageStore:
    """Persistent SQLite WAL store supporting SHA-256 idempotency and dead-letter replay."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        if str(self.db_path) != ":memory:":
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA busy_timeout=5000;")
        self._init_schema()

    def close(self) -> None:
        """Close the SQLite connection."""
        self._conn.close()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS triage_records (
                content_hash TEXT PRIMARY KEY,
                incident_id TEXT NOT NULL,
                severity TEXT NOT NULL,
                category TEXT NOT NULL,
                component TEXT NOT NULL,
                record_json TEXT NOT NULL,
                needs_review INTEGER NOT NULL,
                repair_attempts INTEGER NOT NULL,
                retry_attempts INTEGER NOT NULL,
                latency_ms REAL NOT NULL,
                provider TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS dead_letter_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                incident_id TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                raw_payload TEXT NOT NULL,
                failure_stage TEXT NOT NULL,
                last_error TEXT NOT NULL,
                raw_model_output TEXT,
                attempts INTEGER NOT NULL,
                replayed INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS run_metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_label TEXT NOT NULL,
                summary_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """
        )
        self._conn.commit()

    def get_record_by_hash(self, content_hash: str) -> dict[str, object] | None:
        """Return an existing triage record if this content hash was already processed."""
        row = self._conn.execute(
            "SELECT * FROM triage_records WHERE content_hash = ?",
            (content_hash,),
        ).fetchone()
        if row is None:
            return None
        return {
            "incident_id": row["incident_id"],
            "content_hash": row["content_hash"],
            "record": TriageRecord.model_validate_json(row["record_json"]),
            "needs_review": bool(row["needs_review"]),
            "repair_attempts": int(row["repair_attempts"]),
            "retry_attempts": int(row["retry_attempts"]),
            "latency_ms": float(row["latency_ms"]),
            "provider": row["provider"],
            "created_at": row["created_at"],
        }

    def save_record(
        self,
        incident_id: str,
        content_hash: str,
        record: TriageRecord,
        needs_review: bool,
        repair_attempts: int,
        retry_attempts: int,
        latency_ms: float,
        provider: str,
    ) -> None:
        """Insert or replace a validated triage record."""
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO triage_records (
                    content_hash, incident_id, severity, category, component,
                    record_json, needs_review, repair_attempts, retry_attempts,
                    latency_ms, provider, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(content_hash) DO UPDATE SET
                    incident_id = excluded.incident_id,
                    severity = excluded.severity,
                    category = excluded.category,
                    component = excluded.component,
                    record_json = excluded.record_json,
                    needs_review = excluded.needs_review,
                    repair_attempts = excluded.repair_attempts,
                    retry_attempts = excluded.retry_attempts,
                    latency_ms = excluded.latency_ms,
                    provider = excluded.provider,
                    created_at = excluded.created_at
                """,
                (
                    content_hash,
                    incident_id,
                    record.severity.value,
                    record.category.value,
                    record.component,
                    record.model_dump_json(),
                    1 if needs_review else 0,
                    repair_attempts,
                    retry_attempts,
                    round(latency_ms, 2),
                    provider,
                    _utc_now_iso(),
                ),
            )

    def enqueue_dlq(
        self,
        incident: RawIncident,
        content_hash: str,
        failure_stage: FailureStage,
        last_error: str,
        raw_model_output: str | None,
        attempts: int,
    ) -> int:
        """Persist a terminally failed incident in the dead-letter queue."""
        with self._conn:
            cursor = self._conn.execute(
                """
                INSERT INTO dead_letter_queue (
                    incident_id, content_hash, raw_payload, failure_stage,
                    last_error, raw_model_output, attempts, replayed, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)
                """,
                (
                    incident.incident_id,
                    content_hash,
                    incident.model_dump_json(),
                    failure_stage,
                    last_error[:1000],
                    raw_model_output[:4000] if raw_model_output else None,
                    attempts,
                    _utc_now_iso(),
                ),
            )
            return int(cursor.lastrowid)

    def list_records(
        self, limit: int = 50, needs_review: bool | None = None
    ) -> list[dict[str, object]]:
        """List stored validated records ordered by newest first."""
        if needs_review is None:
            rows = self._conn.execute(
                "SELECT * FROM triage_records ORDER BY created_at DESC, rowid DESC LIMIT ?",
                (limit,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                """
                SELECT * FROM triage_records
                WHERE needs_review = ?
                ORDER BY created_at DESC, rowid DESC LIMIT ?
                """,
                (1 if needs_review else 0, limit),
            ).fetchall()

        return [
            {
                "incident_id": r["incident_id"],
                "content_hash": r["content_hash"],
                "record": json.loads(r["record_json"]),
                "needs_review": bool(r["needs_review"]),
                "repair_attempts": int(r["repair_attempts"]),
                "retry_attempts": int(r["retry_attempts"]),
                "latency_ms": float(r["latency_ms"]),
                "provider": r["provider"],
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    def list_dlq(self, pending_only: bool = True, limit: int = 100) -> list[DeadLetterItem]:
        """Return DLQ items optionally filtered to un-replayed rows."""
        if pending_only:
            rows = self._conn.execute(
                "SELECT * FROM dead_letter_queue WHERE replayed = 0 ORDER BY id ASC LIMIT ?",
                (limit,),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM dead_letter_queue ORDER BY id ASC LIMIT ?",
                (limit,),
            ).fetchall()

        return [
            DeadLetterItem(
                id=int(r["id"]),
                incident_id=r["incident_id"],
                content_hash=r["content_hash"],
                raw_payload=json.loads(r["raw_payload"]),
                failure_stage=r["failure_stage"],
                last_error=r["last_error"],
                raw_model_output=r["raw_model_output"],
                attempts=int(r["attempts"]),
                replayed=bool(r["replayed"]),
                created_at=r["created_at"],
            )
            for r in rows
        ]

    def mark_dlq_replayed(self, dlq_id: int) -> None:
        """Mark a DLQ row as successfully replayed."""
        with self._conn:
            self._conn.execute(
                "UPDATE dead_letter_queue SET replayed = 1 WHERE id = ?",
                (dlq_id,),
            )

    def record_run(self, summary: BatchSummary) -> None:
        """Persist batch run metrics for operational tracking."""
        with self._conn:
            self._conn.execute(
                "INSERT INTO run_metrics (run_label, summary_json, created_at) VALUES (?, ?, ?)",
                (summary.run_label, summary.model_dump_json(), _utc_now_iso()),
            )

    def telemetry(self) -> TelemetrySummary:
        """Compute aggregate counts across triage records, DLQ, and recent runs."""
        total = int(self._conn.execute("SELECT COUNT(*) FROM triage_records").fetchone()[0])
        review_cnt = int(
            self._conn.execute(
                "SELECT COUNT(*) FROM triage_records WHERE needs_review = 1"
            ).fetchone()[0]
        )
        dlq_pending = int(
            self._conn.execute(
                "SELECT COUNT(*) FROM dead_letter_queue WHERE replayed = 0"
            ).fetchone()[0]
        )
        dlq_replayed = int(
            self._conn.execute(
                "SELECT COUNT(*) FROM dead_letter_queue WHERE replayed = 1"
            ).fetchone()[0]
        )

        sev_rows = self._conn.execute(
            "SELECT severity, COUNT(*) AS cnt FROM triage_records GROUP BY severity"
        ).fetchall()
        cat_rows = self._conn.execute(
            "SELECT category, COUNT(*) AS cnt FROM triage_records GROUP BY category"
        ).fetchall()
        run_rows = self._conn.execute(
            "SELECT run_label, summary_json, created_at FROM run_metrics ORDER BY id DESC LIMIT 5"
        ).fetchall()

        return TelemetrySummary(
            records_stored=total,
            needs_review_count=review_cnt,
            dlq_pending=dlq_pending,
            dlq_replayed=dlq_replayed,
            by_severity={r["severity"]: int(r["cnt"]) for r in sev_rows},
            by_category={r["category"]: int(r["cnt"]) for r in cat_rows},
            recent_runs=[
                {
                    "run_label": r["run_label"],
                    "created_at": r["created_at"],
                    "summary": json.loads(r["summary_json"]),
                }
                for r in run_rows
            ],
        )
