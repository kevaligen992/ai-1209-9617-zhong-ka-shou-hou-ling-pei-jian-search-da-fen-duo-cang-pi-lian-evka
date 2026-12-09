"""SQLite WAL ledger with BEGIN IMMEDIATE optimistic locking, idempotency, and rollback."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import sqlite3
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

from truckpart_rank_norm.rank_weight_accum.contracts import WeightStateSnapshot
from truckpart_rank_norm.rank_weight_accum.service import RankWeightAccumService
from truckpart_rank_norm.spare_norm_reducer.contracts import DepotStatShard, NormStatsSnapshot
from truckpart_rank_norm.spare_norm_reducer.service import SpareNormReducerService
from truckpart_rank_norm.stock_skew_fence.service import StockSkewFenceService

from .contracts import (
    IdempotencyConflictError,
    LedgerCommitResult,
    LedgerError,
    NormRuleEntry,
    OptimisticLockConflict,
    RollbackResult,
)


def _to_json(obj: object) -> str:
    return json.dumps(dataclasses.asdict(obj), sort_keys=True, separators=(",", ":"))


def _snapshot_from_json(raw: str) -> NormStatsSnapshot:
    d = json.loads(raw)
    return NormStatsSnapshot(
        norm_version=int(d["norm_version"]),
        valid_count=int(d["valid_count"]),
        padded_count=int(d["padded_count"]),
        means=tuple(float(x) for x in d["means"]),
        variances=tuple(float(x) for x in d["variances"]),
        raw_variances=tuple(float(x) for x in d["raw_variances"]),
        anchor=tuple(str(x) for x in d["anchor"]),
        sum_delta=tuple(str(x) for x in d["sum_delta"]),
        sum_sq_delta=tuple(str(x) for x in d["sum_sq_delta"]),
        applied_shard_ids=tuple(str(x) for x in d["applied_shard_ids"]),
        snapshot_digest=str(d["snapshot_digest"]),
    )


def _weights_from_json(raw: str) -> WeightStateSnapshot:
    d = json.loads(raw)
    return WeightStateSnapshot(
        norm_version=int(d["norm_version"]),
        step_index=int(d["step_index"]),
        weights=tuple(float(x) for x in d["weights"]),
        last_learning_rate=float(d["last_learning_rate"]),
        last_grad_norm=float(d["last_grad_norm"]),
        last_mean_loss=float(d["last_mean_loss"]),
        cumulative_active_samples=int(d["cumulative_active_samples"]),
        state_digest=str(d["state_digest"]),
    )


def _shard_from_json(raw: str) -> DepotStatShard:
    d = json.loads(raw)
    return DepotStatShard(
        shard_id=str(d["shard_id"]),
        depot_id=str(d["depot_id"]),
        norm_version=int(d["norm_version"]),
        valid_count=int(d["valid_count"]),
        padded_count=int(d["padded_count"]),
        anchor=tuple(str(x) for x in d["anchor"]),
        sum_delta=tuple(str(x) for x in d["sum_delta"]),
        sum_sq_delta=tuple(str(x) for x in d["sum_sq_delta"]),
        shard_digest=str(d["shard_digest"]),
    )


class CatalogWalCkptService:
    """Persists normalization rules, shards, and idempotent commits in SQLite WAL."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        if self.db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS ledger_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                current_lock_rev INTEGER NOT NULL,
                active_norm_version INTEGER NOT NULL,
                latest_version_seq INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS norm_rules (
                norm_version INTEGER PRIMARY KEY, lock_rev INTEGER NOT NULL,
                active INTEGER NOT NULL, is_rolled_back INTEGER NOT NULL DEFAULT 0,
                stats_json TEXT NOT NULL, weights_json TEXT NOT NULL,
                created_at REAL NOT NULL, note TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS depot_shards (
                shard_id TEXT PRIMARY KEY, depot_id TEXT NOT NULL,
                norm_version INTEGER NOT NULL, status TEXT NOT NULL,
                shard_json TEXT NOT NULL, updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                idem_key TEXT PRIMARY KEY, operation TEXT NOT NULL,
                payload_hash TEXT NOT NULL, response_json TEXT NOT NULL, created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS audit_events (
                audit_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                ts REAL NOT NULL,
                stage TEXT NOT NULL,
                action TEXT NOT NULL,
                scope TEXT NOT NULL DEFAULT '',
                depot_ids_json TEXT NOT NULL DEFAULT '[]',
                idem_key TEXT NOT NULL DEFAULT '',
                prev_digest TEXT NOT NULL DEFAULT '',
                event_digest TEXT NOT NULL DEFAULT '',
                input_digest TEXT NOT NULL DEFAULT '',
                output_digest TEXT NOT NULL DEFAULT '',
                before_digest TEXT NOT NULL DEFAULT '',
                after_digest TEXT NOT NULL DEFAULT '',
                detail_json TEXT NOT NULL DEFAULT '{}'
            );
            CREATE TABLE IF NOT EXISTS alert_events (
                alert_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                ts REAL NOT NULL,
                severity TEXT NOT NULL,
                code TEXT NOT NULL,
                depot_id TEXT NOT NULL DEFAULT '',
                title TEXT NOT NULL,
                message TEXT NOT NULL DEFAULT '',
                metrics_json TEXT NOT NULL DEFAULT '{}',
                evidence_ref TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'OPEN'
            );
            CREATE TABLE IF NOT EXISTS reconcile_runs (
                run_id TEXT PRIMARY KEY,
                scenario_id TEXT NOT NULL,
                scope TEXT NOT NULL,
                ts REAL NOT NULL,
                report_json TEXT NOT NULL,
                report_digest TEXT NOT NULL,
                idem_key TEXT NOT NULL DEFAULT ''
            );
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_audit_run ON audit_events(run_id, seq)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_alerts_run ON alert_events(run_id, ts)"
        )

    def journal_mode(self) -> str:
        row = self._conn.execute("PRAGMA journal_mode").fetchone()
        return str(row[0]).lower() if row else ""

    def close(self) -> None:
        self._conn.close()

    def bootstrap_if_empty(
        self, initial_stats: NormStatsSnapshot, initial_weights: WeightStateSnapshot, note: str = "bootstrap"
    ) -> NormRuleEntry:
        """Seed version 1 checkpoint if ledger_meta is uninitialized."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            meta = self._conn.execute("SELECT * FROM ledger_meta WHERE id = 1").fetchone()
            if meta is not None:
                row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (int(meta["active_norm_version"]),)).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_rule(row)
            now = time.time()
            s_v1 = dataclasses.replace(initial_stats, norm_version=1)
            w_v1 = dataclasses.replace(initial_weights, norm_version=1)
            self._conn.execute(
                "INSERT INTO norm_rules (norm_version, lock_rev, active, is_rolled_back, stats_json, weights_json, created_at, note) VALUES (1, 1, 1, 0, ?, ?, ?, ?)",
                (_to_json(s_v1), _to_json(w_v1), now, note),
            )
            self._conn.execute("INSERT INTO ledger_meta (id, current_lock_rev, active_norm_version, latest_version_seq) VALUES (1, 1, 1, 1)")
            row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = 1").fetchone()
            self._conn.execute("COMMIT")
            return self._row_to_rule(row)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def get_active_rule(self) -> NormRuleEntry:
        meta = self._conn.execute("SELECT active_norm_version FROM ledger_meta WHERE id = 1").fetchone()
        if meta is None:
            raise LedgerError("ledger has not been bootstrapped")
        row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (int(meta["active_norm_version"]),)).fetchone()
        if row is None:
            raise LedgerError("active norm_version missing from norm_rules")
        return self._row_to_rule(row)

    def get_current_lock_rev(self) -> int:
        meta = self._conn.execute("SELECT current_lock_rev FROM ledger_meta WHERE id = 1").fetchone()
        if meta is None:
            raise LedgerError("ledger has not been bootstrapped")
        return int(meta["current_lock_rev"])

    def list_rule_versions(self) -> tuple[NormRuleEntry, ...]:
        rows = self._conn.execute("SELECT * FROM norm_rules ORDER BY norm_version ASC").fetchall()
        return tuple(self._row_to_rule(r) for r in rows)

    def list_shards(self, status: str | None = None) -> tuple[tuple[str, str, int, str], ...]:
        sql = "SELECT shard_id, depot_id, norm_version, status FROM depot_shards"
        rows = self._conn.execute(f"{sql} ORDER BY shard_id ASC").fetchall() if status is None else self._conn.execute(f"{sql} WHERE status = ? ORDER BY shard_id ASC", (status,)).fetchall()
        return tuple((str(r["shard_id"]), str(r["depot_id"]), int(r["norm_version"]), str(r["status"])) for r in rows)

    def list_shard_snapshots(self, status: str | None = None) -> tuple[DepotStatShard, ...]:
        """Parse persisted shard JSON into DepotStatShard snapshots for reproducibility checks."""
        if status is None:
            rows = self._conn.execute("SELECT shard_json FROM depot_shards ORDER BY shard_id ASC").fetchall()
        else:
            rows = self._conn.execute(
                "SELECT shard_json FROM depot_shards WHERE status = ? ORDER BY shard_id ASC", (status,)
            ).fetchall()
        return tuple(_shard_from_json(str(r["shard_json"])) for r in rows)

    def lookup_commit_idempotency(
        self, idempotency_key: str, payload_hash: str
    ) -> LedgerCommitResult | None:
        """Check whether a commit idempotency key already exists and verify payload hash."""
        cached = self._check_idempotency(idempotency_key, "commit_batch", payload_hash)
        if cached is None:
            return None
        data = json.loads(cached)
        row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (int(data["norm_version"]),)).fetchone()
        return LedgerCommitResult(
            rule=self._row_to_rule(row),
            new_lock_rev=int(data["new_lock_rev"]),
            replayed=True,
            committed_shard_ids=tuple(data["committed_shard_ids"]),
        )

    def commit_batch_update(
        self,
        expected_lock_rev: int,
        idempotency_key: str,
        stats_snapshot: NormStatsSnapshot,
        weight_snapshot: WeightStateSnapshot,
        shards: Sequence[DepotStatShard],
        note: str = "batch_commit",
        fence: StockSkewFenceService | None = None,
        payload_hash_override: str | None = None,
    ) -> LedgerCommitResult:
        """Atomically persist a new rule version and depot shards under optimistic lock."""
        if not idempotency_key.strip():
            raise LedgerError("idempotency_key must be non-empty")
        if payload_hash_override is not None:
            payload_hash = payload_hash_override
        else:
            payload_obj = {
                "expected_lock_rev": expected_lock_rev,
                "stats": dataclasses.asdict(stats_snapshot),
                "weights": dataclasses.asdict(weight_snapshot),
                "shards": [dataclasses.asdict(s) for s in sorted(shards, key=lambda x: x.shard_id)],
                "note": note,
            }
            payload_hash = hashlib.sha256(json.dumps(payload_obj, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cached = self._check_idempotency(idempotency_key, "commit_batch", payload_hash)
            if cached is not None:
                data = json.loads(cached)
                row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (int(data["norm_version"]),)).fetchone()
                self._conn.execute("COMMIT")
                return LedgerCommitResult(self._row_to_rule(row), int(data["new_lock_rev"]), True, tuple(data["committed_shard_ids"]))

            meta = self._conn.execute("SELECT * FROM ledger_meta WHERE id = 1").fetchone()
            if meta is None:
                raise LedgerError("ledger has not been bootstrapped")
            actual_rev, active_ver, latest_seq = int(meta["current_lock_rev"]), int(meta["active_norm_version"]), int(meta["latest_version_seq"])
            if actual_rev != expected_lock_rev:
                raise OptimisticLockConflict(expected_lock_rev, actual_rev)
            if stats_snapshot.norm_version != active_ver or weight_snapshot.norm_version != active_ver:
                raise LedgerError(f"stale base version: stats={stats_snapshot.norm_version}, weights={weight_snapshot.norm_version}, active={active_ver}")

            new_version, new_lock_rev, now = latest_seq + 1, actual_rev + 1, time.time()
            s_new = dataclasses.replace(stats_snapshot, norm_version=new_version)
            w_new = dataclasses.replace(weight_snapshot, norm_version=new_version)
            self._conn.execute("UPDATE norm_rules SET active = 0 WHERE active = 1")
            self._conn.execute(
                "INSERT INTO norm_rules (norm_version, lock_rev, active, is_rolled_back, stats_json, weights_json, created_at, note) VALUES (?, ?, 1, 0, ?, ?, ?, ?)",
                (new_version, new_lock_rev, _to_json(s_new), _to_json(w_new), now, note),
            )
            committed_ids: list[str] = []
            for shard in sorted(shards, key=lambda s: s.shard_id):
                s_stamped = dataclasses.replace(shard, norm_version=new_version)
                self._conn.execute(
                    "INSERT OR REPLACE INTO depot_shards (shard_id, depot_id, norm_version, status, shard_json, updated_at) VALUES (?, ?, ?, 'APPLIED', ?, ?)",
                    (s_stamped.shard_id, s_stamped.depot_id, new_version, _to_json(s_stamped), now),
                )
                committed_ids.append(s_stamped.shard_id)
            self._conn.execute(
                "UPDATE ledger_meta SET current_lock_rev = ?, active_norm_version = ?, latest_version_seq = ? WHERE id = 1",
                (new_lock_rev, new_version, new_version),
            )
            resp_json = json.dumps({"norm_version": new_version, "new_lock_rev": new_lock_rev, "committed_shard_ids": committed_ids}, sort_keys=True)
            self._store_idempotency(idempotency_key, "commit_batch", payload_hash, resp_json, now)
            row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (new_version,)).fetchone()
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

        if fence is not None:
            retired = [r.norm_version for r in self.list_rule_versions() if r.norm_version != new_version]
            fence.synchronize_version(new_version, retired)
        return LedgerCommitResult(self._row_to_rule(row), new_lock_rev, False, tuple(committed_ids))

    def retract_depot_shard(
        self,
        shard_id: str,
        expected_lock_rev: int,
        idempotency_key: str,
        reducer: SpareNormReducerService,
        fence: StockSkewFenceService | None = None,
    ) -> LedgerCommitResult:
        """Retract a previously applied depot shard and publish a clean checkpoint."""
        payload_hash = hashlib.sha256(json.dumps({"shard_id": shard_id, "expected_lock_rev": expected_lock_rev}, sort_keys=True).encode("utf-8")).hexdigest()
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cached = self._check_idempotency(idempotency_key, "retract_shard", payload_hash)
            if cached is not None:
                data = json.loads(cached)
                row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (int(data["norm_version"]),)).fetchone()
                self._conn.execute("COMMIT")
                return LedgerCommitResult(self._row_to_rule(row), int(data["new_lock_rev"]), True, (), shard_id)

            meta = self._conn.execute("SELECT * FROM ledger_meta WHERE id = 1").fetchone()
            if meta is None:
                raise LedgerError("ledger has not been bootstrapped")
            actual_rev, active_ver, latest_seq = int(meta["current_lock_rev"]), int(meta["active_norm_version"]), int(meta["latest_version_seq"])
            if actual_rev != expected_lock_rev:
                raise OptimisticLockConflict(expected_lock_rev, actual_rev)
            shard_row = self._conn.execute("SELECT * FROM depot_shards WHERE shard_id = ?", (shard_id,)).fetchone()
            if shard_row is None or str(shard_row["status"]) != "APPLIED":
                raise LedgerError(f"shard_id {shard_id!r} cannot be retracted")

            active_rule = self._row_to_rule(self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (active_ver,)).fetchone())
            aligned_shard = dataclasses.replace(_shard_from_json(str(shard_row["shard_json"])), norm_version=active_rule.stats.norm_version)
            updated_stats = reducer.retract_shard(active_rule.stats, aligned_shard)

            new_version, new_lock_rev, now = latest_seq + 1, actual_rev + 1, time.time()
            s_new = dataclasses.replace(updated_stats, norm_version=new_version)
            w_new = dataclasses.replace(active_rule.weights, norm_version=new_version)
            self._conn.execute("UPDATE norm_rules SET active = 0 WHERE active = 1")
            self._conn.execute(
                "INSERT INTO norm_rules (norm_version, lock_rev, active, is_rolled_back, stats_json, weights_json, created_at, note) VALUES (?, ?, 1, 0, ?, ?, ?, ?)",
                (new_version, new_lock_rev, _to_json(s_new), _to_json(w_new), now, f"retract:{shard_id}"),
            )
            self._conn.execute("UPDATE depot_shards SET status = 'RETRACTED', updated_at = ? WHERE shard_id = ?", (now, shard_id))
            self._conn.execute(
                "UPDATE ledger_meta SET current_lock_rev = ?, active_norm_version = ?, latest_version_seq = ? WHERE id = 1",
                (new_lock_rev, new_version, new_version),
            )
            resp_json = json.dumps({"norm_version": new_version, "new_lock_rev": new_lock_rev}, sort_keys=True)
            self._store_idempotency(idempotency_key, "retract_shard", payload_hash, resp_json, now)
            row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (new_version,)).fetchone()
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

        if fence is not None:
            retired = [r.norm_version for r in self.list_rule_versions() if r.norm_version != new_version]
            fence.synchronize_version(new_version, retired)
        return LedgerCommitResult(self._row_to_rule(row), new_lock_rev, False, (), shard_id)

    def rollback_to_version(
        self, target_version: int, expected_lock_rev: int, idempotency_key: str, fence: StockSkewFenceService | None = None
    ) -> RollbackResult:
        """Roll back active rule to target_version and fence superseded versions and shards."""
        payload_hash = hashlib.sha256(json.dumps({"target_version": target_version, "expected_lock_rev": expected_lock_rev}, sort_keys=True).encode("utf-8")).hexdigest()
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cached = self._check_idempotency(idempotency_key, "rollback", payload_hash)
            if cached is not None:
                data = json.loads(cached)
                row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (int(data["restored_version"]),)).fetchone()
                self._conn.execute("COMMIT")
                return RollbackResult(self._row_to_rule(row), int(data["new_lock_rev"]), tuple(int(v) for v in data["invalidated_versions"]), tuple(str(s) for s in data["fenced_shard_ids"]), True)

            meta = self._conn.execute("SELECT * FROM ledger_meta WHERE id = 1").fetchone()
            if meta is None:
                raise LedgerError("ledger has not been bootstrapped")
            actual_rev = int(meta["current_lock_rev"])
            if actual_rev != expected_lock_rev:
                raise OptimisticLockConflict(expected_lock_rev, actual_rev)
            if self._conn.execute("SELECT 1 FROM norm_rules WHERE norm_version = ?", (target_version,)).fetchone() is None:
                raise LedgerError(f"target norm_version {target_version} does not exist")

            invalidated = [int(r["norm_version"]) for r in self._conn.execute("SELECT norm_version FROM norm_rules WHERE norm_version > ? ORDER BY norm_version ASC", (target_version,)).fetchall()]
            fenced_shards = [str(r["shard_id"]) for r in self._conn.execute("SELECT shard_id FROM depot_shards WHERE norm_version > ? ORDER BY shard_id ASC", (target_version,)).fetchall()]
            new_lock_rev, now = actual_rev + 1, time.time()
            self._conn.execute("UPDATE norm_rules SET active = 0")
            self._conn.execute("UPDATE norm_rules SET active = 0, is_rolled_back = 1 WHERE norm_version > ?", (target_version,))
            self._conn.execute("UPDATE norm_rules SET active = 1, is_rolled_back = 0, lock_rev = ? WHERE norm_version = ?", (new_lock_rev, target_version))
            self._conn.execute("UPDATE depot_shards SET status = 'FENCED', updated_at = ? WHERE norm_version > ?", (now, target_version))
            self._conn.execute("UPDATE ledger_meta SET current_lock_rev = ?, active_norm_version = ? WHERE id = 1", (new_lock_rev, target_version))
            resp_json = json.dumps({"restored_version": target_version, "new_lock_rev": new_lock_rev, "invalidated_versions": invalidated, "fenced_shard_ids": fenced_shards}, sort_keys=True)
            self._store_idempotency(idempotency_key, "rollback", payload_hash, resp_json, now)
            restored_row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (target_version,)).fetchone()
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

        if fence is not None:
            fence.record_rollback(target_version, invalidated)
        return RollbackResult(self._row_to_rule(restored_row), new_lock_rev, tuple(invalidated), tuple(fenced_shards), False)

    def _check_idempotency(self, idem_key: str, operation: str, payload_hash: str) -> str | None:
        row = self._conn.execute("SELECT operation, payload_hash, response_json FROM idempotency_keys WHERE idem_key = ?", (idem_key,)).fetchone()
        if row is None:
            return None
        if str(row["operation"]) != operation or str(row["payload_hash"]) != payload_hash:
            raise IdempotencyConflictError(idem_key)
        return str(row["response_json"])

    # ------------------------------------------------------------------
    # Reconciliation evidence: append-only audit chain, alerts, run reports
    # ------------------------------------------------------------------

    def append_audit_event(
        self,
        *,
        audit_id: str,
        run_id: str,
        seq: int,
        stage: str,
        action: str,
        scope: str = "",
        depot_ids: Sequence[str] = (),
        idem_key: str = "",
        prev_digest: str = "",
        event_digest: str = "",
        input_digest: str = "",
        output_digest: str = "",
        before_digest: str = "",
        after_digest: str = "",
        detail: Mapping[str, Any] | None = None,
        ts: float | None = None,
    ) -> None:
        """Append one tamper-linked audit evidence record (idempotent by audit_id)."""
        now = time.time() if ts is None else float(ts)
        self._conn.execute(
            """
            INSERT OR IGNORE INTO audit_events (
                audit_id, run_id, seq, ts, stage, action, scope, depot_ids_json, idem_key,
                prev_digest, event_digest, input_digest, output_digest, before_digest, after_digest,
                detail_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                audit_id, run_id, int(seq), now, stage, action, scope,
                json.dumps(sorted(depot_ids), sort_keys=True, separators=(",", ":")),
                idem_key, prev_digest, event_digest, input_digest, output_digest,
                before_digest, after_digest,
                json.dumps(detail or {}, sort_keys=True, separators=(",", ":"), default=str),
            ),
        )

    def list_audit_events(self, run_id: str | None = None) -> tuple[dict[str, Any], ...]:
        """Return audit evidence rows ordered by run sequence for reproducibility."""
        if run_id is None:
            rows = self._conn.execute("SELECT * FROM audit_events ORDER BY run_id ASC, seq ASC").fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM audit_events WHERE run_id = ? ORDER BY seq ASC", (run_id,)
            ).fetchall()
        return tuple(
            {
                "audit_id": str(r["audit_id"]),
                "run_id": str(r["run_id"]),
                "seq": int(r["seq"]),
                "ts": float(r["ts"]),
                "stage": str(r["stage"]),
                "action": str(r["action"]),
                "scope": str(r["scope"]),
                "depot_ids": json.loads(str(r["depot_ids_json"])),
                "idem_key": str(r["idem_key"]),
                "prev_digest": str(r["prev_digest"]),
                "event_digest": str(r["event_digest"]),
                "input_digest": str(r["input_digest"]),
                "output_digest": str(r["output_digest"]),
                "before_digest": str(r["before_digest"]),
                "after_digest": str(r["after_digest"]),
                "detail": json.loads(str(r["detail_json"])),
            }
            for r in rows
        )

    def append_alert(
        self,
        *,
        alert_id: str,
        run_id: str,
        severity: str,
        code: str,
        title: str,
        message: str = "",
        depot_id: str = "",
        metrics: Mapping[str, Any] | None = None,
        evidence_ref: str = "",
        status: str = "OPEN",
        ts: float | None = None,
    ) -> None:
        """Persist a downstream warning/alert linked to a reconciliation run."""
        now = time.time() if ts is None else float(ts)
        self._conn.execute(
            """
            INSERT OR IGNORE INTO alert_events (
                alert_id, run_id, ts, severity, code, depot_id, title, message,
                metrics_json, evidence_ref, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                alert_id, run_id, now, severity, code, depot_id, title, message,
                json.dumps(metrics or {}, sort_keys=True, separators=(",", ":"), default=str),
                evidence_ref, status,
            ),
        )

    def list_alerts(self, run_id: str | None = None) -> tuple[dict[str, Any], ...]:
        if run_id is None:
            rows = self._conn.execute("SELECT * FROM alert_events ORDER BY ts ASC, alert_id ASC").fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM alert_events WHERE run_id = ? ORDER BY ts ASC, alert_id ASC", (run_id,)
            ).fetchall()
        return tuple(
            {
                "alert_id": str(r["alert_id"]),
                "run_id": str(r["run_id"]),
                "ts": float(r["ts"]),
                "severity": str(r["severity"]),
                "code": str(r["code"]),
                "depot_id": str(r["depot_id"]),
                "title": str(r["title"]),
                "message": str(r["message"]),
                "metrics": json.loads(str(r["metrics_json"])),
                "evidence_ref": str(r["evidence_ref"]),
                "status": str(r["status"]),
            }
            for r in rows
        )

    def save_reconcile_run(
        self,
        *,
        run_id: str,
        scenario_id: str,
        scope: str,
        report_json: str,
        report_digest: str,
        idem_key: str = "",
        ts: float | None = None,
    ) -> None:
        """Persist the adjudicated reconciliation report as immutable run evidence."""
        now = time.time() if ts is None else float(ts)
        self._conn.execute(
            """
            INSERT INTO reconcile_runs (run_id, scenario_id, scope, ts, report_json, report_digest, idem_key)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id) DO UPDATE SET
                scenario_id=excluded.scenario_id, scope=excluded.scope, ts=excluded.ts,
                report_json=excluded.report_json, report_digest=excluded.report_digest,
                idem_key=excluded.idem_key
            """,
            (run_id, scenario_id, scope, now, report_json, report_digest, idem_key),
        )

    def get_reconcile_run(self, run_id: str) -> dict[str, Any] | None:
        row = self._conn.execute("SELECT * FROM reconcile_runs WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            return None
        return {
            "run_id": str(row["run_id"]),
            "scenario_id": str(row["scenario_id"]),
            "scope": str(row["scope"]),
            "ts": float(row["ts"]),
            "report": json.loads(str(row["report_json"])),
            "report_digest": str(row["report_digest"]),
            "idem_key": str(row["idem_key"]),
        }

    def list_reconcile_runs(self) -> tuple[dict[str, Any], ...]:
        rows = self._conn.execute("SELECT run_id, scenario_id, scope, ts, report_digest FROM reconcile_runs ORDER BY ts ASC").fetchall()
        return tuple(
            {
                "run_id": str(r["run_id"]),
                "scenario_id": str(r["scenario_id"]),
                "scope": str(r["scope"]),
                "ts": float(r["ts"]),
                "report_digest": str(r["report_digest"]),
            }
            for r in rows
        )

    def publish_reconciled_checkpoint(
        self,
        *,
        expected_lock_rev: int,
        idempotency_key: str,
        stats_snapshot: NormStatsSnapshot,
        weight_snapshot: WeightStateSnapshot,
        shards: Sequence[DepotStatShard],
        run_id: str,
        scope: str,
        note: str,
        fence: StockSkewFenceService | None = None,
    ) -> LedgerCommitResult:
        """Publish the adjudicated canonical re-baseline with self-consistent digests.

        Unlike :meth:`commit_batch_update`, every persisted digest is recomputed for the
        newly allocated norm_version so the audit ledger can be reproduced exactly. All
        incident-era APPLIED shards not carried by the canonical set are marked
        ``SUPERSEDED`` so the registered shard set matches the re-baseline.
        """
        payload_obj = {
            "kind": "reconcile_publish",
            "run_id": run_id,
            "scope": scope,
            "expected_lock_rev": expected_lock_rev,
            "stats": dataclasses.asdict(stats_snapshot),
            "weights": dataclasses.asdict(weight_snapshot),
            "shards": [dataclasses.asdict(s) for s in sorted(shards, key=lambda s: s.shard_id)],
            "note": note,
        }
        payload_hash = hashlib.sha256(
            json.dumps(payload_obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cached = self._check_idempotency(idempotency_key, "reconcile_publish", payload_hash)
            if cached is not None:
                data = json.loads(cached)
                row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (int(data["norm_version"]),)).fetchone()
                self._conn.execute("COMMIT")
                return LedgerCommitResult(
                    self._row_to_rule(row), int(data["new_lock_rev"]), True,
                    tuple(data["committed_shard_ids"]),
                )

            meta = self._conn.execute("SELECT * FROM ledger_meta WHERE id = 1").fetchone()
            if meta is None:
                raise LedgerError("ledger has not been bootstrapped")
            actual_rev, active_ver, latest_seq = int(meta["current_lock_rev"]), int(meta["active_norm_version"]), int(meta["latest_version_seq"])
            if actual_rev != expected_lock_rev:
                raise OptimisticLockConflict(expected_lock_rev, actual_rev)
            if stats_snapshot.norm_version != active_ver or weight_snapshot.norm_version != active_ver:
                raise LedgerError(
                    f"stale base version for reconcile publish: stats={stats_snapshot.norm_version}, "
                    f"weights={weight_snapshot.norm_version}, active={active_ver}"
                )

            new_version, new_lock_rev, now = latest_seq + 1, actual_rev + 1, time.time()

            s_new = dataclasses.replace(
                stats_snapshot,
                norm_version=new_version,
                snapshot_digest=SpareNormReducerService._digest_state(
                    new_version, stats_snapshot.valid_count, stats_snapshot.anchor,
                    stats_snapshot.sum_delta, stats_snapshot.sum_sq_delta,
                ),
            )
            w_new = dataclasses.replace(
                weight_snapshot,
                norm_version=new_version,
                state_digest=RankWeightAccumService._digest_weights(
                    new_version, weight_snapshot.step_index, weight_snapshot.weights
                ),
            )

            canonical_ids: list[str] = []
            stamped_shards: list[DepotStatShard] = []
            for shard in sorted(shards, key=lambda s: s.shard_id):
                s_stamped = dataclasses.replace(
                    shard,
                    norm_version=new_version,
                    shard_digest=SpareNormReducerService._digest_state(
                        new_version, shard.valid_count, shard.anchor,
                        shard.sum_delta, shard.sum_sq_delta,
                    ),
                )
                stamped_shards.append(s_stamped)
                canonical_ids.append(s_stamped.shard_id)

            self._conn.execute("UPDATE norm_rules SET active = 0 WHERE active = 1")
            self._conn.execute(
                "INSERT INTO norm_rules (norm_version, lock_rev, active, is_rolled_back, stats_json, weights_json, created_at, note) VALUES (?, ?, 1, 0, ?, ?, ?, ?)",
                (new_version, new_lock_rev, _to_json(s_new), _to_json(w_new), now, note),
            )
            for s_stamped in stamped_shards:
                self._conn.execute(
                    "INSERT OR REPLACE INTO depot_shards (shard_id, depot_id, norm_version, status, shard_json, updated_at) VALUES (?, ?, ?, 'APPLIED', ?, ?)",
                    (s_stamped.shard_id, s_stamped.depot_id, new_version, _to_json(s_stamped), now),
                )
            placeholders = ",".join("?" for _ in canonical_ids)
            self._conn.execute(
                f"UPDATE depot_shards SET status = 'SUPERSEDED', updated_at = ? "
                f"WHERE status = 'APPLIED' AND shard_id NOT IN ({placeholders})",
                (now, *canonical_ids),
            )
            self._conn.execute(
                "UPDATE ledger_meta SET current_lock_rev = ?, active_norm_version = ?, latest_version_seq = ? WHERE id = 1",
                (new_lock_rev, new_version, new_version),
            )
            resp_json = json.dumps(
                {"norm_version": new_version, "new_lock_rev": new_lock_rev, "committed_shard_ids": canonical_ids},
                sort_keys=True,
            )
            self._store_idempotency(idempotency_key, "reconcile_publish", payload_hash, resp_json, now)
            row = self._conn.execute("SELECT * FROM norm_rules WHERE norm_version = ?", (new_version,)).fetchone()
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

        if fence is not None:
            retired = [r.norm_version for r in self.list_rule_versions() if r.norm_version != new_version]
            fence.synchronize_version(new_version, retired)
        return LedgerCommitResult(self._row_to_rule(row), new_lock_rev, False, tuple(canonical_ids))

    def _store_idempotency(self, idem_key: str, operation: str, payload_hash: str, response_json: str, created_at: float) -> None:
        self._conn.execute("INSERT INTO idempotency_keys (idem_key, operation, payload_hash, response_json, created_at) VALUES (?, ?, ?, ?, ?)", (idem_key, operation, payload_hash, response_json, created_at))

    @staticmethod
    def _row_to_rule(row: sqlite3.Row) -> NormRuleEntry:
        return NormRuleEntry(
            norm_version=int(row["norm_version"]),
            lock_rev=int(row["lock_rev"]),
            active=bool(row["active"]),
            is_rolled_back=bool(row["is_rolled_back"]),
            stats=_snapshot_from_json(str(row["stats_json"])),
            weights=_weights_from_json(str(row["weights_json"])),
            created_at=float(row["created_at"]),
            note=str(row["note"]),
        )
