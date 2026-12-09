"""Tests for the reconciliation subsystem: scope adjudication, linkage, evidence, red lines."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from truckpart_rank_norm import RankNormCoordinator, cli
from truckpart_rank_norm.catalog_wal_ckpt import CatalogWalCkptService
from truckpart_rank_norm.http_api import RankNormHttpRouter
from truckpart_rank_norm.reconciliation import (
    EVENT_SHARD_RETRACT,
    SCOPE_DEPOT_REBUILD,
    SCOPE_FULL_REBASE,
    SCOPE_TARGETED_SHARD,
    ReconcileConfig,
    ReconciliationService,
    build_incident_scenario,
    run_incident_reconciliation,
)

MIXED_AFFECTED = {"CN-WH-02", "CN-CD-03", "CN-JN-01"}
ALL_DEPOTS = {
    "CN-JN-01", "CN-WH-02", "CN-CD-03",
    "CN-SY-04", "CN-XA-05", "CN-GZ-06",
}


class ReconciliationTestBase(unittest.TestCase):
    def _run(self, variant: str = "mixed", config: ReconcileConfig | None = None,
             run_id: str | None = None, seed: int = 20261209):
        coord = RankNormCoordinator(":memory:")
        service = ReconciliationService(coord, config or ReconcileConfig())
        bundle = build_incident_scenario(coord, variant=variant, seed=seed)
        report = service.reconcile(bundle, run_id or f"test-{variant}-{seed}")
        return coord, service, bundle, report


class TestScopeAdjudication(ReconciliationTestBase):
    def test_local_incident_adjudicates_targeted_shard_and_converges(self) -> None:
        coord, _svc, bundle, report = self._run("local")
        try:
            self.assertTrue(report.success)
            decision = report.decision
            self.assertEqual(decision.scope, SCOPE_TARGETED_SHARD)
            self.assertEqual(decision.scope_label_zh, "仓片级定点纠偏")
            self.assertEqual(decision.affected_depot_count, 1)
            affected = {d.depot_id for d in report.deviations if d.affected}
            self.assertEqual(affected, {"CN-WH-02"})
            self.assertEqual(decision.replay_record_count,
                             sum(e.record_count for e in bundle.events))
            # Multi-end convergence: reconciled leaderboard is byte-digest identical to canonical.
            lb = report.leaderboard
            self.assertTrue(report.convergence_passed)
            self.assertTrue(report.multi_end_consistent)
            self.assertEqual(lb.reconciled_digest, lb.canonical_digest)
            self.assertEqual(lb.max_reconciled_score_diff, 0.0)
            self.assertEqual(lb.reconciled_rank_inversions, 0)
            # The drifted online leaderboard genuinely diverged before correction.
            self.assertGreater(lb.online_rank_inversions, 0)
            self.assertNotEqual(lb.online_digest, lb.canonical_digest)
            self.assertTrue(report.redlines_passed)
            self.assertTrue(report.audit_chain_valid)
            self.assertTrue(report.ledger_reproducible)
        finally:
            coord.close()

    def test_mixed_incident_adjudicates_depot_rebuild_with_escalation_trace(self) -> None:
        coord, _svc, bundle, report = self._run("mixed")
        try:
            self.assertTrue(report.success)
            decision = report.decision
            self.assertEqual(decision.scope, SCOPE_DEPOT_REBUILD)
            self.assertEqual(decision.affected_depot_count, 3)
            affected = {d.depot_id for d in report.deviations if d.affected}
            self.assertEqual(affected, MIXED_AFFECTED)
            self.assertEqual(decision.replay_record_count, 50)
            self.assertTrue(any("TARGETED_SHARD" in step for step in decision.escalation_history))
            self.assertTrue(any("DEPOT_REBUILD" in step for step in decision.escalation_history))
            # One real shard withdrawal action and two backfill linkage actions.
            retract_actions = [a for a in report.actions if a.kind == "SHARD_RETRACT_EXECUTED"]
            self.assertEqual(len(retract_actions), 1)
            self.assertEqual(retract_actions[0].status, "APPLIED")
            self.assertIsNotNone(retract_actions[0].ledger_version)
            backfill_actions = [a for a in report.actions if a.kind == "BACKFILL_LINKED"]
            self.assertEqual(len(backfill_actions), 2)
            # Alerts link every disturbance class plus the scope decision.
            codes = {a.code for a in report.alerts}
            self.assertIn("SHARD_WITHDRAWN", codes)
            self.assertIn("OUT_OF_ORDER_BACKFILL", codes)
            self.assertIn("SMALL_STEP_PATCH_CONSOLIDATED", codes)
            self.assertIn("LEADERBOARD_RANK_DRIFT", codes)
            self.assertIn("SCOPE_DEPOT_REBUILD", codes)
            # Audit chain covers the full linkage lifecycle.
            stages = [e.stage for e in report.audit_chain]
            for expected in ("RUN_STARTED", "DETECTION", "SCOPE_ADJUDICATION",
                             "SHARD_WITHDRAWAL", "REBASE_PUBLISH", "BACKFILL_LINKAGE",
                             "LEADERBOARD_VERIFY", "REDLINE_GUARD", "RUN_COMPLETED"):
                self.assertIn(expected, stages)
        finally:
            coord.close()

    def test_wide_incident_adjudicates_full_rebase_across_all_depots(self) -> None:
        coord, _svc, bundle, report = self._run("wide")
        try:
            self.assertTrue(report.success)
            decision = report.decision
            self.assertEqual(decision.scope, SCOPE_FULL_REBASE)
            self.assertEqual(decision.affected_depot_count, 6)
            self.assertEqual({d.depot_id for d in report.deviations if d.affected}, ALL_DEPOTS)
            self.assertEqual(decision.replay_record_count, len(bundle.truth_records))
            retract_actions = [a for a in report.actions if a.kind == "SHARD_RETRACT_EXECUTED"]
            self.assertEqual(len(retract_actions), 2)
            self.assertEqual(
                sum(1 for a in report.alerts if a.code == "SHARD_WITHDRAWN"), 2
            )
            self.assertEqual(
                sum(1 for a in report.alerts if a.code == "OUT_OF_ORDER_BACKFILL"), 3
            )
            self.assertEqual(
                sum(1 for a in report.alerts if a.code == "SMALL_STEP_PATCH_CONSOLIDATED"), 1
            )
            self.assertEqual(report.final_active_version, coord.ledger.get_active_rule().norm_version)
        finally:
            coord.close()

    def test_tight_drift_thresholds_force_full_rebase_for_mixed(self) -> None:
        cfg = ReconcileConfig(
            targeted_weight_drift=1e-12, targeted_score_drift=1e-12,
            depot_weight_drift=1e-12, depot_score_drift=1e-12,
            full_weight_drift=1e-12, full_score_drift=1e-12,
        )
        coord, _svc, _bundle, report = self._run("mixed", config=cfg, run_id="test-tight")
        try:
            self.assertEqual(report.decision.scope, SCOPE_FULL_REBASE)
            self.assertTrue(report.convergence_passed)
        finally:
            coord.close()

    def test_config_from_mapping_accepts_aliases_and_defaults(self) -> None:
        cfg = ReconcileConfig.from_mapping(
            {"reconcile_local_depot_limit": 3, "reconcile_wide_depot_limit": 9,
             "reconcile_max_peak_bytes": 12345}
        )
        self.assertEqual(cfg.local_depot_limit, 3)
        self.assertEqual(cfg.wide_depot_limit, 9)
        self.assertEqual(cfg.max_peak_bytes, 12345)
        defaulted = ReconcileConfig.from_mapping(None)
        self.assertEqual(defaulted.local_depot_limit, 2)
        with self.assertRaises(Exception):
            ReconcileConfig(local_depot_limit=0).validate()


class TestLedgerEvidenceAndIdempotency(ReconciliationTestBase):
    def test_audit_chain_alerts_and_run_are_persisted_in_wal_ledger(self) -> None:
        coord, _svc, bundle, report = self._run("mixed", run_id="test-evidence")
        try:
            rows = coord.ledger.list_audit_events("test-evidence")
            self.assertEqual(len(rows), len(report.audit_chain))
            self.assertTrue(report.audit_chain_valid)
            alert_rows = coord.ledger.list_alerts("test-evidence")
            self.assertEqual(len(alert_rows), len(report.alerts))
            run_row = coord.ledger.get_reconcile_run("test-evidence")
            self.assertIsNotNone(run_row)
            self.assertEqual(run_row["scope"], SCOPE_DEPOT_REBUILD)
            self.assertEqual(len(run_row["report_digest"]), 16)
            # Every audit row carries a linked previous digest and a non-empty event digest.
            prev = ""
            for row in rows:
                self.assertEqual(row["prev_digest"], prev)
                self.assertTrue(row["event_digest"])
                prev = row["event_digest"]
        finally:
            coord.close()

    def test_repeated_run_same_run_id_is_idempotent_and_does_not_duplicate_evidence(self) -> None:
        coord, service, bundle, first = self._run("mixed", run_id="test-idem")
        try:
            second = service.reconcile(bundle, "test-idem")
            self.assertTrue(second.replayed)
            self.assertEqual(second.corrected_digest, first.corrected_digest)
            self.assertEqual(len(coord.ledger.list_audit_events("test-idem")), len(first.audit_chain))
            # A new service instance against the same ledger replays from the run table.
            fresh_service = ReconciliationService(coord, ReconcileConfig())
            third = fresh_service.reconcile(bundle, "test-idem")
            self.assertTrue(third.replayed)
            self.assertTrue(third.success)
            self.assertEqual(len(coord.ledger.list_audit_events("test-idem")), len(first.audit_chain))
        finally:
            coord.close()

    def test_shard_registry_ends_canonical_applied_retracted_and_superseded(self) -> None:
        coord, _svc, bundle, report = self._run("mixed", run_id="test-shards")
        try:
            applied = [sid for sid, _d, _v, st in coord.ledger.list_shards(status="APPLIED")]
            retracted = [sid for sid, _d, _v, st in coord.ledger.list_shards(status="RETRACTED")]
            superseded = [sid for sid, _d, _v, st in coord.ledger.list_shards(status="SUPERSEDED")]
            self.assertEqual(len(applied), 6)
            self.assertTrue(all(sid.startswith("recon-baseline-") for sid in applied))
            self.assertEqual(len(retracted), 1)
            retract_event = next(e for e in bundle.events if e.kind == EVENT_SHARD_RETRACT)
            self.assertIn(retract_event.shard_id, retracted)
            # Six core shards + the CD backfill + JN patch incident shards are superseded.
            self.assertEqual(len(superseded), 8)
            # The active ledger rule is the published canonical checkpoint and reproduces digests.
            self.assertTrue(report.ledger_reproducible)
            state = coord.ledger_state()
            self.assertEqual(state["active_norm_version"], report.final_active_version)
        finally:
            coord.close()

    def test_file_db_evidence_survives_new_connection(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "reconcile.sqlite3"
            report, coord, owned = run_incident_reconciliation(
                db_path=str(db_path), variant="mixed", run_id="file-evidence"
            )
            self.assertTrue(owned)
            try:
                self.assertTrue(report.success)
                self.assertEqual(coord.ledger.journal_mode(), "wal")
            finally:
                coord.close()
            reopened = CatalogWalCkptService(db_path=db_path)
            try:
                self.assertEqual(len(reopened.list_audit_events("file-evidence")),
                                 len(report.audit_chain))
                self.assertGreaterEqual(len(reopened.list_alerts("file-evidence")), 4)
                run_row = reopened.get_reconcile_run("file-evidence")
                self.assertIsNotNone(run_row)
                self.assertEqual(run_row["scope"], SCOPE_DEPOT_REBUILD)
            finally:
                reopened.close()


class TestRedlineGuard(ReconciliationTestBase):
    def test_breaching_limits_marks_redlines_failed_and_emits_critical_alert(self) -> None:
        cfg = ReconcileConfig(max_verify_duration_ms=0.001, max_peak_bytes=1)
        coord, _svc, _bundle, report = self._run("local", config=cfg, run_id="test-redline-breach")
        try:
            self.assertFalse(report.redlines.passed)
            self.assertFalse(report.success)
            self.assertTrue(report.convergence_passed)  # correction still completes correctly
            self.assertTrue(any(
                alert.code == "REDLINE_BREACH" and alert.severity == "CRITICAL"
                for alert in report.alerts
            ))
        finally:
            coord.close()

    def test_default_redlines_have_large_margin(self) -> None:
        _coord, _svc, _bundle, report = self._run("wide", run_id="test-redline-ok")
        self.assertTrue(report.redlines.passed)
        self.assertLess(report.redlines.duration_ms, report.redlines.duration_limit_ms)
        self.assertLess(report.redlines.peak_bytes, report.redlines.memory_limit_bytes)


class TestReconcileCliAndHttp(ReconciliationTestBase):
    def test_cli_run_reconcile_function_reports_mixed_scope(self) -> None:
        payload = cli.run_reconcile(db_path=":memory:", scenario="mixed", items=72)
        self.assertTrue(payload["success"])
        self.assertEqual(payload["command"], "reconcile")
        self.assertEqual(payload["decision"]["scope"], SCOPE_DEPOT_REBUILD)
        self.assertTrue(payload["leaderboard"]["reconciled_matches_canonical"])

    def test_cli_main_reconcile_alias_prints_json_and_returns_zero(self) -> None:
        for command in ("reconcile", "reconciliation"):
            buffer = io.StringIO()
            with contextlib.redirect_stdout(buffer):
                code = cli.main([command, "--scenario", "local"])
            self.assertEqual(code, 0)
            payload = json.loads(buffer.getvalue())
            self.assertEqual(payload["decision"]["scope"], SCOPE_TARGETED_SHARD)
            self.assertTrue(payload["success"])

    def test_http_reconcile_endpoints_via_router(self) -> None:
        coord = RankNormCoordinator(":memory:")
        router = RankNormHttpRouter(coord)
        try:
            status, body = router.dispatch(
                "POST", "/api/v1/reconcile/incident",
                json.dumps({"scenario": "wide", "items": 72}).encode("utf-8"),
            )
            self.assertEqual(status, 200)
            self.assertTrue(body["success"])
            self.assertEqual(body["decision"]["scope"], SCOPE_FULL_REBASE)
            run_id = body["run_id"]

            status, lb = router.dispatch("GET", f"/api/v1/reconcile/leaderboard?run_id={run_id}")
            self.assertEqual(status, 200)
            self.assertEqual(lb["leaderboard"]["reconciled_digest"],
                             lb["leaderboard"]["canonical_digest"])

            status, audit = router.dispatch("GET", f"/api/v1/reconcile/audit?run_id={run_id}")
            self.assertEqual(status, 200)
            self.assertGreaterEqual(len(audit["audit_events"]), 8)

            status, alerts = router.dispatch("GET", f"/api/v1/reconcile/alerts?run_id={run_id}")
            self.assertEqual(status, 200)
            self.assertTrue(any(a["code"] == "SCOPE_FULL_REBASE" for a in alerts["alerts"]))

            status, runs = router.dispatch("GET", "/api/v1/reconcile/runs")
            self.assertEqual(status, 200)
            self.assertTrue(any(r["run_id"] == run_id for r in runs["runs"]))

            status_missing, err_missing = router.dispatch("GET", "/api/v1/reconcile/leaderboard")
            self.assertEqual(status_missing, 400)
            self.assertEqual(err_missing["error"], "missing_run_id")

            status_404, err_404 = router.dispatch(
                "GET", "/api/v1/reconcile/leaderboard?run_id=does-not-exist"
            )
            self.assertEqual(status_404, 404)
            self.assertEqual(err_404["error"], "run_not_found")

            status_bad, bad = router.dispatch(
                "POST", "/api/v1/reconcile/incident",
                json.dumps({"scenario": "bogus"}).encode("utf-8"),
            )
            self.assertEqual(status_bad, 400)
            self.assertEqual(bad["error"], "invalid_scenario")
        finally:
            coord.close()


if __name__ == "__main__":
    unittest.main()
