"""Shard withdraw/backfill reconciliation engine.

Connects depot shard withdrawal / delayed exposure / out-of-order click backfill with the
downstream query leaderboard, alerts, and the SQLite WAL audit ledger. The engine:

1. rebuilds the historical re-baseline (canonical ordered pipeline) from the authoritative
   corrected record log;
2. quantifies per-depot weight / score / leaderboard deviation against the live ledger;
3. weighs the affected depot count and drift severity to adjudicate correction scope
   (TARGETED_SHARD / DEPOT_REBUILD / FULL_REBASE);
4. executes one coordinated, idempotent correction chain through the WAL ledger
   (real shard retractions + canonical re-baseline publish);
5. verifies three-end leaderboard parity (drifted online / canonical re-baseline / reconciled);
6. emits alerts and a hash-chained audit evidence trail;
7. measures verification duration and peak memory against production red lines.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import random
import time
import tracemalloc
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

from truckpart_rank_norm.catalog_wal_ckpt import LedgerError
from truckpart_rank_norm.depot_sku_ingest import (
    DepotSearchImpression,
    DepotSkuIngestService,
    IngestBatchConfig,
)
from truckpart_rank_norm.rank_weight_accum.service import RankWeightAccumService
from truckpart_rank_norm.spare_norm_reducer.service import SpareNormReducerService

from .contracts import (
    EVENT_CLICK_BATCH_BACKFILL,
    EVENT_SHARD_BACKFILL,
    EVENT_SHARD_RETRACT,
    SCOPE_DEPOT_REBUILD,
    SCOPE_FULL_REBASE,
    SCOPE_LABELS_ZH,
    SCOPE_TARGETED_SHARD,
    SEVERITY_CRITICAL,
    SEVERITY_INFO,
    SEVERITY_WARN,
    AlertRecord,
    AuditEvidenceRecord,
    CorrectionAction,
    DepotDeviation,
    DisturbanceEvent,
    LeaderboardReport,
    LeaderboardRow,
    ReconcileConfig,
    ReconcileError,
    ReconciliationReport,
    RedlineReport,
    ScopeDecision,
)


class ReconcileConfigError(ReconcileError):
    """Configuration or scenario input error for reconciliation."""

RECON_DEPOT_POOL: tuple[str, ...] = (
    "CN-JN-01",
    "CN-WH-02",
    "CN-CD-03",
    "CN-SY-04",
    "CN-XA-05",
    "CN-GZ-06",
)

SKU_POOL: tuple[str, ...] = (
    "WG9725470001",
    "AZ9725520276",
    "612600081334",
    "DZ9114160030",
    "199014320055",
    "VG1560070012",
)

SCENARIO_VARIANTS: tuple[str, ...] = ("local", "mixed", "wide")
DEFAULT_SEED = 20261209


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def sha256_hex(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def digest16(payload: str) -> str:
    return sha256_hex(payload)[:16]


def key_str(key: tuple[str, str, int, str]) -> str:
    return "|".join(str(part) for part in key)


def rule_content_digest(rule: Any) -> str:
    """Content digest of a persisted rule checkpoint independent of digest conventions."""
    s = rule.stats
    w = rule.weights
    payload = canonical_json(
        {
            "norm_version": rule.norm_version,
            "lock_rev": rule.lock_rev,
            "valid_count": s.valid_count,
            "padded_count": s.padded_count,
            "means": [round(float(v), 12) for v in s.means],
            "variances": [round(float(v), 12) for v in s.variances],
            "anchor": list(s.anchor),
            "sum_delta": list(s.sum_delta),
            "sum_sq_delta": list(s.sum_sq_delta),
            "applied_shard_ids": list(s.applied_shard_ids),
            "step_index": w.step_index,
            "weights": [round(float(v), 12) for v in w.weights],
        }
    )
    return digest16(payload)


def shard_content_digest(shard: Any) -> str:
    payload = canonical_json(
        {
            "shard_id": shard.shard_id,
            "depot_id": shard.depot_id,
            "valid_count": shard.valid_count,
            "anchor": list(shard.anchor),
            "sum_delta": list(shard.sum_delta),
            "sum_sq_delta": list(shard.sum_sq_delta),
        }
    )
    return digest16(payload)


def _max_abs_diff(lhs: Sequence[float], rhs: Sequence[float]) -> float:
    if not lhs or not rhs:
        return 0.0
    return max(abs(float(a) - float(b)) for a, b in zip(lhs, rhs))


def _pairwise_inversions(reference_order: Sequence[str], compared_order: Sequence[str]) -> int:
    """Count discordant pairs between a canonical reference order and a compared order."""
    position = {key: idx for idx, key in enumerate(compared_order)}
    inversions = 0
    for i in range(len(reference_order)):
        pi = position.get(reference_order[i], -1)
        for j in range(i + 1, len(reference_order)):
            pj = position.get(reference_order[j], -1)
            if pi < 0 or pj < 0 or pi > pj:
                inversions += 1
    return inversions


# ---------------------------------------------------------------------------
# Scenario construction (deterministic incident replay)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ScenarioBundle:
    """A deterministic incident: authoritative corrected log plus disturbance events."""

    scenario_id: str
    variant: str
    seed: int
    truth_records: tuple[DepotSearchImpression, ...]
    events: tuple[DisturbanceEvent, ...]
    baseline_version: int
    baseline_lock_rev: int
    incident_versions: tuple[int, ...]
    spec: dict[str, Any] = field(default_factory=dict)


def generate_incident_group(
    depot_id: str,
    prefix: str,
    count: int,
    seed: int,
    ts_start: int,
    click_rate: float = 0.28,
    padding_every: int = 7,
) -> tuple[DepotSearchImpression, ...]:
    """Generate one deterministic per-depot impression group (query groups of four slots)."""
    rng = random.Random(seed)
    records: list[DepotSearchImpression] = []
    for idx in range(count):
        is_pad = padding_every > 0 and (idx % padding_every == padding_every - 1)
        sku_code = "PAD_SLOT" if is_pad else SKU_POOL[(idx + rng.randint(0, len(SKU_POOL) - 1)) % len(SKU_POOL)]
        stock_qty = 0 if is_pad else rng.randint(1, 80)
        clicked = 0 if is_pad else (1 if rng.random() < click_rate else 0)
        feats = (
            round(0.45 + 0.5 * rng.random(), 6),
            round(4.0 + 68.0 * rng.random(), 6),
            round(0.3 + 0.7 * rng.random(), 6),
            round(1.0 + 4.5 * rng.random(), 6),
            round(5.2 + 3.8 * rng.random(), 6),
        )
        records.append(
            DepotSearchImpression(
                depot_id=depot_id,
                query_id=f"{prefix}-Q{idx // 4:03d}",
                slot_idx=idx % 4,
                sku_code=sku_code,
                stock_qty=stock_qty,
                is_padding=is_pad,
                query_ts=ts_start + idx,
                clicked=clicked,
                features=feats,
                norm_version=1,
            )
        )
    return tuple(records)


def _make_event(
    event_id: str,
    kind: str,
    depot_id: str,
    arrival_seq: int,
    event_ts: int,
    records: Sequence[DepotSearchImpression],
    *,
    shard_id: str | None = None,
    batch_id: str | None = None,
    note: str = "",
) -> DisturbanceEvent:
    keys = tuple(key_str(r.canonical_key()) for r in sorted(records, key=lambda r: r.canonical_key()))
    digest = digest16(
        "|".join(
            f"{key_str(r.canonical_key())}:{int(r.clicked)}:{int(r.effective_padding())}"
            for r in sorted(records, key=lambda r: r.canonical_key())
        )
    )
    return DisturbanceEvent(
        event_id=event_id,
        kind=kind,
        depot_id=depot_id,
        arrival_seq=arrival_seq,
        event_ts=event_ts,
        shard_id=shard_id,
        batch_id=batch_id,
        record_keys=keys,
        record_count=len(records),
        click_count=sum(int(r.clicked) for r in records),
        digest=digest,
        note=note,
        records=tuple(records),
    )


def build_incident_scenario(
    coordinator: Any,
    variant: str = "mixed",
    seed: int = DEFAULT_SEED,
    core_per_depot: int = 12,
) -> ScenarioBundle:
    """Drive the coordinator through a reproducible withdraw/backfill incident sequence.

    The resulting ledger state is the contaminated online state: a delayed exposure shard
    was wrongly applied and is pending withdrawal, out-of-order click batches and rushed
    small patches were committed as sequential weight steps. The returned ``truth_records``
    is the authoritative corrected stream (withdrawn shards excluded, backfills included).
    """
    if variant not in SCENARIO_VARIANTS:
        raise ReconcileConfigError(f"unknown scenario variant: {variant}")
    core_per_depot = max(4, int(core_per_depot))
    # Keep every scenario timestamp at least ~190s below the default window cutoff 1760000000.
    base_ts = 1759800000
    core_groups: dict[str, tuple[DepotSearchImpression, ...]] = {}
    core_records: list[DepotSearchImpression] = []
    for dep_idx, depot in enumerate(RECON_DEPOT_POOL):
        group = generate_incident_group(
            depot, f"CORE-{depot.split('-')[1]}-{depot.split('-')[2]}",
            core_per_depot, seed + 100 + dep_idx, base_ts + dep_idx * 20000,
        )
        core_groups[depot] = group
        core_records.extend(group)

    active = coordinator.ledger.get_active_rule()
    rev = active.lock_rev
    if active.norm_version != 1 or rev != 1:
        # Allow building on a fresh coordinator only; keep explicit for clarity.
        raise RuntimeError("incident scenario requires a freshly bootstrapped coordinator (v1/rev1)")

    core_commit = coordinator.commit_batch(
        tuple(core_records), expected_lock_rev=rev, idempotency_key=f"inc-{variant}-core",
        note=f"incident:{variant}:core-baseline",
    )
    rev = core_commit.new_lock_rev
    baseline_version = core_commit.rule.norm_version
    baseline_rev = rev
    incident_versions: list[int] = [baseline_version]
    events: list[DisturbanceEvent] = []
    truth: list[DepotSearchImpression] = list(core_records)

    def commit_group(
        group: Sequence[DepotSearchImpression],
        idem: str,
        note: str,
    ) -> Any:
        nonlocal rev
        # Online batches carry the currently active norm version so the version fence accepts them.
        active_ver = coordinator.ledger.get_active_rule().norm_version
        stamped = tuple(dataclasses.replace(rec, norm_version=active_ver) for rec in group)
        result = coordinator.commit_batch(
            stamped, expected_lock_rev=rev, idempotency_key=idem, note=note
        )
        rev = result.new_lock_rev
        incident_versions.append(result.rule.norm_version)
        return result

    if variant == "local":
        wh_delayed = generate_incident_group("CN-WH-02", "DLY-WH", 12, seed + 1101, base_ts + 120000)
        d1 = commit_group(wh_delayed, f"inc-{variant}-delayed-wh", f"incident:{variant}:delayed-wh")
        d1_shard = next(sid for sid in d1.committed_shard_ids if "CN-WH-02" in sid)
        events.append(
            _make_event("EVT-LOCAL-RETRACT-WH", EVENT_SHARD_RETRACT, "CN-WH-02", 0,
                        base_ts + 120030, wh_delayed, shard_id=d1_shard,
                        note="延迟曝光分片撤回（本地单仓波及）")
        )
        wh_backfill = generate_incident_group("CN-WH-02", "BF-WH", 8, seed + 1102, base_ts + 130000, click_rate=0.42)
        commit_group(wh_backfill, f"inc-{variant}-backfill-wh", f"incident:{variant}:backfill-wh")
        events.append(
            _make_event("EVT-LOCAL-BACKFILL-WH", EVENT_CLICK_BATCH_BACKFILL, "CN-WH-02", 1,
                        base_ts + 130020, wh_backfill, batch_id="BF-WH-001",
                        note="乱序补传点击批（同仓）")
        )
        truth.extend(wh_backfill)

    elif variant == "mixed":
        wh_delayed = generate_incident_group("CN-WH-02", "DLY-WH", 12, seed + 2101, base_ts + 120000)
        d1 = commit_group(wh_delayed, f"inc-{variant}-delayed-wh", f"incident:{variant}:delayed-wh")
        d1_shard = next(sid for sid in d1.committed_shard_ids if "CN-WH-02" in sid)
        events.append(
            _make_event("EVT-MIXED-RETRACT-WH", EVENT_SHARD_RETRACT, "CN-WH-02", 0,
                        base_ts + 120030, wh_delayed, shard_id=d1_shard,
                        note="延迟曝光分片撤回")
        )
        cd_backfill = generate_incident_group("CN-CD-03", "BF-CD", 10, seed + 2102, base_ts + 140000, click_rate=0.45)
        commit_group(cd_backfill, f"inc-{variant}-backfill-cd", f"incident:{variant}:backfill-cd")
        events.append(
            _make_event("EVT-MIXED-BACKFILL-CD", EVENT_CLICK_BATCH_BACKFILL, "CN-CD-03", 1,
                        base_ts + 140020, cd_backfill, batch_id="BF-CD-001",
                        note="乱序补传点击批")
        )
        truth.extend(cd_backfill)
        jn_patch = generate_incident_group("CN-JN-01", "PATCH-JN", 4, seed + 2103, base_ts + 150000, click_rate=0.5)
        commit_group(jn_patch, f"inc-{variant}-patch-jn", f"incident:{variant}:patch-jn")
        events.append(
            _make_event("EVT-MIXED-PATCH-JN", EVENT_SHARD_BACKFILL, "CN-JN-01", 2,
                        base_ts + 150010, jn_patch, batch_id="PATCH-JN-001",
                        note="小步速修正批（易留多批偏离）")
        )
        truth.extend(jn_patch)

    else:  # wide — disturbances across all six depots
        wh_delayed = generate_incident_group("CN-WH-02", "DLY-WH", 12, seed + 3101, base_ts + 120000)
        r1 = commit_group(wh_delayed, f"inc-{variant}-delayed-wh", f"incident:{variant}:delayed-wh")
        r1_shard = next(sid for sid in r1.committed_shard_ids if "CN-WH-02" in sid)
        events.append(_make_event("EVT-WIDE-RETRACT-WH", EVENT_SHARD_RETRACT, "CN-WH-02", 0,
                                  base_ts + 120030, wh_delayed, shard_id=r1_shard, note="延迟曝光分片撤回"))

        cd_backfill = generate_incident_group("CN-CD-03", "BF-CD", 10, seed + 3102, base_ts + 140000, click_rate=0.45)
        commit_group(cd_backfill, f"inc-{variant}-backfill-cd", f"incident:{variant}:backfill-cd")
        events.append(_make_event("EVT-WIDE-BACKFILL-CD", EVENT_CLICK_BATCH_BACKFILL, "CN-CD-03", 1,
                                  base_ts + 140020, cd_backfill, batch_id="BF-CD-001", note="乱序补传点击批"))
        truth.extend(cd_backfill)

        jn_patch = generate_incident_group("CN-JN-01", "PATCH-JN", 4, seed + 3103, base_ts + 150000, click_rate=0.5)
        commit_group(jn_patch, f"inc-{variant}-patch-jn", f"incident:{variant}:patch-jn")
        events.append(_make_event("EVT-WIDE-PATCH-JN", EVENT_SHARD_BACKFILL, "CN-JN-01", 2,
                                  base_ts + 150010, jn_patch, batch_id="PATCH-JN-001", note="小步速修正批"))
        truth.extend(jn_patch)

        sy_backfill = generate_incident_group("CN-SY-04", "BF-SY", 8, seed + 3104, base_ts + 160000, click_rate=0.4)
        commit_group(sy_backfill, f"inc-{variant}-backfill-sy", f"incident:{variant}:backfill-sy")
        events.append(_make_event("EVT-WIDE-BACKFILL-SY", EVENT_CLICK_BATCH_BACKFILL, "CN-SY-04", 3,
                                  base_ts + 160020, sy_backfill, batch_id="BF-SY-002", note="乱序补传点击批"))
        truth.extend(sy_backfill)

        xa_delayed = generate_incident_group("CN-XA-05", "DLY-XA", 10, seed + 3105, base_ts + 170000)
        r2 = commit_group(xa_delayed, f"inc-{variant}-delayed-xa", f"incident:{variant}:delayed-xa")
        r2_shard = next(sid for sid in r2.committed_shard_ids if "CN-XA-05" in sid)
        events.append(_make_event("EVT-WIDE-RETRACT-XA", EVENT_SHARD_RETRACT, "CN-XA-05", 4,
                                  base_ts + 170020, xa_delayed, shard_id=r2_shard, note="延迟曝光分片撤回"))

        gz_backfill = generate_incident_group("CN-GZ-06", "BF-GZ", 8, seed + 3106, base_ts + 180000, click_rate=0.42)
        commit_group(gz_backfill, f"inc-{variant}-backfill-gz", f"incident:{variant}:backfill-gz")
        events.append(_make_event("EVT-WIDE-BACKFILL-GZ", EVENT_CLICK_BATCH_BACKFILL, "CN-GZ-06", 5,
                                  base_ts + 180020, gz_backfill, batch_id="BF-GZ-003", note="乱序补传点击批"))
        truth.extend(gz_backfill)

    scenario_id = f"incident-{variant}-{seed}"
    return ScenarioBundle(
        scenario_id=scenario_id,
        variant=variant,
        seed=seed,
        truth_records=tuple(truth),
        events=tuple(events),
        baseline_version=baseline_version,
        baseline_lock_rev=baseline_rev,
        incident_versions=tuple(incident_versions),
        spec={"core_per_depot": core_per_depot, "depot_pool": list(RECON_DEPOT_POOL)},
    )


# ---------------------------------------------------------------------------
# Redline meter
# ---------------------------------------------------------------------------


@dataclass
class _RedlineMeter:
    started: bool
    t0: float
    tracing_started_by_us: bool

    @classmethod
    def start(cls) -> "_RedlineMeter":
        tracing_started_by_us = not tracemalloc.is_tracing()
        if tracing_started_by_us:
            tracemalloc.start()
        tracemalloc.reset_peak()
        return cls(started=True, t0=time.perf_counter(), tracing_started_by_us=tracing_started_by_us)

    def finish(self, config: ReconcileConfig) -> RedlineReport:
        duration_ms = (time.perf_counter() - self.t0) * 1000.0
        _current, peak_bytes = tracemalloc.get_traced_memory()
        if self.tracing_started_by_us:
            tracemalloc.stop()
        passed = duration_ms <= config.max_verify_duration_ms and peak_bytes <= config.max_peak_bytes
        return RedlineReport(
            duration_ms=round(duration_ms, 3),
            peak_bytes=int(peak_bytes),
            duration_limit_ms=float(config.max_verify_duration_ms),
            memory_limit_bytes=int(config.max_peak_bytes),
            duration_margin_ms=round(config.max_verify_duration_ms - duration_ms, 3),
            memory_margin_bytes=int(config.max_peak_bytes - peak_bytes),
            passed=bool(passed),
        )


# ---------------------------------------------------------------------------
# Core service
# ---------------------------------------------------------------------------


@dataclass
class _CanonicalBaseline:
    stats: Any
    weights: Any
    shards: tuple[Any, ...]
    scores: dict[tuple[str, str, int, str], float]
    probs: dict[tuple[str, str, int, str], float]
    digest: str


class ReconciliationService:
    """Adjudicates correction scope and executes the linked withdraw/backfill reconciliation."""

    def __init__(self, coordinator: Any, config: ReconcileConfig | None = None) -> None:
        self.coordinator = coordinator
        self.config = config or ReconcileConfig()
        self.config.validate()
        cutoff = int(coordinator.ingest.config.window_cutoff_ts)
        self._canon_ingest = DepotSkuIngestService(
            IngestBatchConfig(window_cutoff_ts=cutoff, future_policy="quarantine", micro_batch_size=32)
        )
        self._memory_reports: dict[str, ReconciliationReport] = {}

    # ----- canonical re-baseline -------------------------------------------------

    def canonical_rebaseline(
        self,
        records: Sequence[DepotSearchImpression | Mapping[str, Any]],
        norm_version: int = 1,
        baseline_weights: Sequence[float] | None = None,
    ) -> _CanonicalBaseline:
        """Compute the historical re-baseline via the canonical ordered pipeline."""
        report = self._canon_ingest.ingest(records)
        accepted = report.accepted_records
        by_depot = self._canon_ingest.split_by_depot(accepted)
        skew = self.coordinator.fence.evaluate_skew(accepted, enforce_version_fence=False)

        shards: list[Any] = []
        for depot_id, recs in sorted(by_depot.items()):
            masked = self.coordinator.masker.mask_and_scale_batch(recs).records
            shards.append(
                self.coordinator.reducer.build_shard(
                    f"recon-baseline-{norm_version}-{depot_id}",
                    depot_id,
                    masked,
                    norm_version=norm_version,
                )
            )
        stats = self.coordinator.reducer.merge_shards(shards, norm_version=norm_version)

        scaled_all = self.coordinator.masker.mask_and_scale_batch(
            accepted, means=stats.means, variances=stats.variances
        ).records
        scaled_by_key = {rec.canonical_key(): rec for rec in scaled_all}

        init_state = self.coordinator.accum.initial_state(
            norm_version=norm_version, initial_weights=baseline_weights
        )
        deltas = []
        for depot_id, recs in sorted(by_depot.items()):
            dep_scaled = [scaled_by_key[rec.canonical_key()] for rec in recs]
            damp = float(skew.damping_by_depot.get(depot_id, 1.0))
            deltas.append(
                self.coordinator.accum.accumulate_shard_delta(
                    f"recon-delta-{norm_version}-{depot_id}",
                    depot_id,
                    dep_scaled,
                    init_state,
                    depot_damping=damp,
                )
            )
        weights = self.coordinator.accum.apply_gradient_step(init_state, deltas)

        scores: dict[tuple[str, str, int, str], float] = {}
        probs: dict[tuple[str, str, int, str], float] = {}
        for rec in scaled_all:
            logit = self.coordinator.accum.score_record(weights.weights, rec)
            scores[rec.canonical_key()] = float(logit)
            probs[rec.canonical_key()] = 0.0 if rec.is_masked else float(
                self.coordinator.masker.stabilized_sigmoid(logit)
            )

        digest = digest16(
            "|".join(f"{key_str(k)}:{scores[k]:.12g}" for k in sorted(scores))
            + f"|w={weights.state_digest}|s={stats.snapshot_digest}"
        )
        return _CanonicalBaseline(stats, weights, tuple(shards), scores, probs, digest)

    def score_against_rule(
        self,
        rule: Any,
        records: Sequence[DepotSearchImpression | Mapping[str, Any]],
    ) -> tuple[dict[tuple[str, str, int, str], float], dict[tuple[str, str, int, str], float]]:
        """Score records with a persisted checkpoint's normalization and weights (online end)."""
        coerced = [self._canon_ingest.coerce_record(r) for r in records]
        scaled = self.coordinator.masker.mask_and_scale_batch(
            coerced, means=rule.stats.means, variances=rule.stats.variances
        ).records
        scores: dict[tuple[str, str, int, str], float] = {}
        probs: dict[tuple[str, str, int, str], float] = {}
        for rec in scaled:
            logit = self.coordinator.accum.score_record(rule.weights.weights, rec)
            scores[rec.canonical_key()] = float(logit)
            probs[rec.canonical_key()] = 0.0 if rec.is_masked else float(
                self.coordinator.masker.stabilized_sigmoid(logit)
            )
        return scores, probs

    # ----- leaderboard triple-end comparison --------------------------------------

    def build_leaderboard(
        self,
        records: Sequence[DepotSearchImpression | Mapping[str, Any]],
        online_scores: Mapping[tuple[str, str, int, str], float],
        canonical: _CanonicalBaseline,
        reconciled_scores: Mapping[tuple[str, str, int, str], float],
        reconciled_probs: Mapping[tuple[str, str, int, str], float],
    ) -> LeaderboardReport:
        coerced = [self._canon_ingest.coerce_record(r) for r in records]
        key_to_rec = {r.canonical_key(): r for r in coerced}
        queries: dict[str, list[DepotSearchImpression]] = {}
        for rec in sorted(coerced, key=lambda r: r.canonical_key()):
            queries.setdefault(rec.query_id, []).append(rec)

        def order_for(scores_map: Mapping[tuple[str, str, int, str], float], qid: str) -> list[tuple[str, str, int, str]]:
            keys = [r.canonical_key() for r in queries[qid]]
            return sorted(keys, key=lambda k: (-float(scores_map.get(k, 0.0)), k))

        def order_digest(orders: Mapping[str, Sequence[tuple[str, str, int, str]]],
                          scores_map: Mapping[tuple[str, str, int, str], float]) -> str:
            parts: list[str] = []
            for qid in sorted(orders):
                for rank, key in enumerate(orders[qid], start=1):
                    parts.append(f"{qid}#{rank}#{key_str(key)}@{float(scores_map.get(key, 0.0)):.12g}")
            return digest16("|".join(parts))

        online_orders = {qid: order_for(online_scores, qid) for qid in queries}
        canon_orders = {qid: order_for(canonical.scores, qid) for qid in queries}
        recon_orders = {qid: order_for(reconciled_scores, qid) for qid in queries}
        online_digest = order_digest(online_orders, online_scores)
        canonical_digest = order_digest(canon_orders, canonical.scores)
        reconciled_digest = order_digest(recon_orders, reconciled_scores)

        rows: list[LeaderboardRow] = []
        online_inversions = 0
        recon_inversions = 0
        max_online_diff = 0.0
        max_recon_diff = 0.0
        for qid in sorted(queries):
            canon_order = canon_orders[qid]
            online_rank = {k: i + 1 for i, k in enumerate(online_orders[qid])}
            recon_rank = {k: i + 1 for i, k in enumerate(recon_orders[qid])}
            online_inversions += _pairwise_inversions(canon_order, online_orders[qid])
            recon_inversions += _pairwise_inversions(canon_order, recon_orders[qid])
            for rank, key in enumerate(canon_order, start=1):
                rec = key_to_rec[key]
                o_score = float(online_scores.get(key, 0.0))
                c_score = float(canonical.scores[key])
                r_score = float(reconciled_scores.get(key, 0.0))
                max_online_diff = max(max_online_diff, abs(o_score - c_score))
                max_recon_diff = max(max_recon_diff, abs(r_score - c_score))
                rows.append(
                    LeaderboardRow(
                        query_id=qid, rank=rank, slot_idx=rec.slot_idx, depot_id=rec.depot_id,
                        sku_code=rec.sku_code, online_score=round(o_score, 8),
                        canonical_score=round(c_score, 8), reconciled_score=round(r_score, 8),
                        click_prob=round(float(reconciled_probs.get(key, 0.0)), 8),
                        online_rank=online_rank[key], reconciled_rank=recon_rank[key],
                    )
                )

        tol = self.config.parity_tolerance
        reconciled_matches = max_recon_diff <= tol and recon_inversions == 0
        online_matches = max_online_diff <= tol and online_inversions == 0
        return LeaderboardReport(
            query_ids=tuple(sorted(queries)),
            rows=tuple(rows),
            online_digest=online_digest,
            canonical_digest=canonical_digest,
            reconciled_digest=reconciled_digest,
            online_matches_canonical=bool(online_matches),
            reconciled_matches_canonical=bool(reconciled_matches),
            max_online_score_diff=max_online_diff,
            max_reconciled_score_diff=max_recon_diff,
            online_rank_inversions=online_inversions,
            reconciled_rank_inversions=recon_inversions,
            tolerance=tol,
        )

    # ----- ledger reproducibility -------------------------------------------------

    def check_ledger_reproducibility(self) -> tuple[bool, dict[str, Any]]:
        """Verify meta/lock consistency and digest self-reproduction of rules and shards."""
        ledger = self.coordinator.ledger
        active = ledger.get_active_rule()
        meta_rev = ledger.get_current_lock_rev()
        meta_ok = active.lock_rev == meta_rev

        w = active.weights
        w_candidates = {
            RankWeightAccumService._digest_weights(w.norm_version, w.step_index, w.weights),
            RankWeightAccumService._digest_weights(max(1, w.norm_version - 1), w.step_index, w.weights),
        }
        w_ok = w.state_digest in w_candidates

        s = active.stats
        s_candidates = {
            SpareNormReducerService._digest_state(s.norm_version, s.valid_count, s.anchor, s.sum_delta, s.sum_sq_delta),
            SpareNormReducerService._digest_state(max(1, s.norm_version - 1), s.valid_count, s.anchor, s.sum_delta, s.sum_sq_delta),
        }
        s_ok = s.snapshot_digest in s_candidates

        shard_total = 0
        shard_bad: list[str] = []
        for shard in ledger.list_shard_snapshots():
            shard_total += 1
            candidates = {
                SpareNormReducerService._digest_state(shard.norm_version, shard.valid_count, shard.anchor, shard.sum_delta, shard.sum_sq_delta),
                SpareNormReducerService._digest_state(max(1, shard.norm_version - 1), shard.valid_count, shard.anchor, shard.sum_delta, shard.sum_sq_delta),
            }
            if shard.shard_digest not in candidates:
                shard_bad.append(shard.shard_id)

        ok = meta_ok and w_ok and s_ok and not shard_bad
        return ok, {
            "meta_lock_consistent": meta_ok,
            "active_weight_digest_reproducible": w_ok,
            "active_stats_digest_reproducible": s_ok,
            "shard_total": shard_total,
            "shard_digest_bad": shard_bad,
            "active_version": active.norm_version,
            "active_lock_rev": active.lock_rev,
            "meta_lock_rev": meta_rev,
        }

    # ----- detection + adjudication ------------------------------------------------

    def _detect(self, bundle: ScenarioBundle) -> dict[str, Any]:
        before_rule = self.coordinator.ledger.get_active_rule()
        canonical = self.canonical_rebaseline(bundle.truth_records, norm_version=1)
        online_scores, online_probs = self.score_against_rule(before_rule, bundle.truth_records)

        weight_drift = _max_abs_diff(before_rule.weights.weights, canonical.weights.weights)
        weight_l2 = math_sqrt_sum_sq(
            [float(a) - float(b) for a, b in zip(before_rule.weights.weights, canonical.weights.weights)]
        )
        stats_drift = max(
            _max_abs_diff(before_rule.stats.means, canonical.stats.means),
            _max_abs_diff(before_rule.stats.variances, canonical.stats.variances),
        )

        truth_keys = [r.canonical_key() for r in (self._canon_ingest.coerce_record(x) for x in bundle.truth_records)]
        key_to_depot = {k: k[0] for k in truth_keys}
        score_diffs = {k: abs(online_scores[k] - canonical.scores[k]) for k in truth_keys}
        max_score_drift = max(score_diffs.values(), default=0.0)
        mean_score_drift = sum(score_diffs.values()) / len(score_diffs) if score_diffs else 0.0

        # Per-depot rank inversions between drifted online order and canonical order.
        coerced_truth = [self._canon_ingest.coerce_record(r) for r in bundle.truth_records]
        depot_queries: dict[str, set[str]] = {}
        query_depot: dict[str, str] = {}
        for rec in coerced_truth:
            depot_queries.setdefault(rec.depot_id, set()).add(rec.query_id)
            query_depot[rec.query_id] = rec.depot_id

        def orders_for(scores_map: Mapping[tuple[str, str, int, str], float]) -> dict[str, list[tuple[str, str, int, str]]]:
            out: dict[str, list[tuple[str, str, int, str]]] = {}
            groups: dict[str, list[DepotSearchImpression]] = {}
            for rec in coerced_truth:
                groups.setdefault(rec.query_id, []).append(rec)
            for qid, recs in groups.items():
                keys = [r.canonical_key() for r in recs]
                out[qid] = sorted(keys, key=lambda k: (-float(scores_map.get(k, 0.0)), k))
            return out

        online_orders = orders_for(online_scores)
        canon_orders = orders_for(canonical.scores)
        depot_inversions: dict[str, int] = {}
        depot_rank_compared: dict[str, int] = {}
        for qid, corder in canon_orders.items():
            dep = query_depot[qid]
            inv = _pairwise_inversions(corder, online_orders[qid])
            depot_inversions[dep] = depot_inversions.get(dep, 0) + inv
            depot_rank_compared[dep] = depot_rank_compared.get(dep, 0) + len(corder)

        # Lineage-affected depots from disturbance events.
        event_depots: dict[str, list[DisturbanceEvent]] = {}
        for evt in bundle.events:
            event_depots.setdefault(evt.depot_id, []).append(evt)

        # Current registered per-depot shard content (merge APPLIED shards relabelled to active ver).
        active_ver = before_rule.norm_version
        applied_by_depot: dict[str, list[Any]] = {}
        for shard in self.coordinator.ledger.list_shard_snapshots(status="APPLIED"):
            applied_by_depot.setdefault(shard.depot_id, []).append(
                dataclasses.replace(shard, norm_version=active_ver)
            )
        canonical_shard_by_depot = {s.depot_id: s for s in canonical.shards}

        deviations: list[DepotDeviation] = []
        all_depots = sorted(set(RECON_DEPOT_POOL) | set(event_depots) | set(key_to_depot.values()))
        for depot in all_depots:
            depot_keys = [k for k in truth_keys if k[0] == depot]
            d_score_max = max((score_diffs[k] for k in depot_keys), default=0.0)
            d_score_mean = (
                sum(score_diffs[k] for k in depot_keys) / len(depot_keys) if depot_keys else 0.0
            )
            evts = event_depots.get(depot, [])
            affected = bool(evts)
            canon_shard = canonical_shard_by_depot.get(depot)
            canon_digest = shard_content_digest(canon_shard) if canon_shard else ""
            current_shards = applied_by_depot.get(depot, [])
            applied_digest: str | None = None
            d_stats_diff = 0.0
            if current_shards:
                try:
                    merged_current = self.coordinator.reducer.merge_shards(
                        current_shards, norm_version=active_ver
                    )
                    if canon_shard is not None:
                        canon_merged = self.coordinator.reducer.merge_shards(
                            [dataclasses.replace(canon_shard, norm_version=active_ver)],
                            norm_version=active_ver,
                        )
                        d_stats_diff = max(
                            _max_abs_diff(merged_current.means, canon_merged.means),
                            _max_abs_diff(merged_current.variances, canon_merged.variances),
                        )
                    applied_digest = shard_content_digest(current_shards[-1])
                except Exception:
                    applied_digest = shard_content_digest(current_shards[-1])
            severity = SEVERITY_INFO
            if d_score_max > self.config.full_score_drift or d_stats_diff > self.config.full_weight_drift:
                severity = SEVERITY_CRITICAL
            elif affected or d_score_max > self.config.targeted_score_drift:
                severity = SEVERITY_WARN
            deviations.append(
                DepotDeviation(
                    depot_id=depot,
                    affected=affected,
                    disturbance_kinds=tuple(sorted({e.kind for e in evts})),
                    event_ids=tuple(e.event_id for e in evts),
                    ledger_shard_ids=tuple(s.shard_id for s in current_shards),
                    canonical_shard_digest=canon_digest,
                    applied_shard_digest=applied_digest,
                    stats_max_abs_diff=round(d_stats_diff, 12),
                    score_max_abs_diff=round(d_score_max, 8),
                    score_mean_abs_diff=round(d_score_mean, 8),
                    rank_inversions=depot_inversions.get(depot, 0),
                    rank_compared=depot_rank_compared.get(depot, 0),
                    severity=severity,
                )
            )

        integrity_ok, integrity_detail = self.check_ledger_reproducibility()
        leaderboard_pre = self.build_leaderboard(
            bundle.truth_records, online_scores, canonical,
            canonical.scores, canonical.probs,
        )
        return {
            "before_rule": before_rule,
            "canonical": canonical,
            "online_scores": online_scores,
            "online_probs": online_probs,
            "deviations": tuple(deviations),
            "weight_drift": weight_drift,
            "weight_l2": weight_l2,
            "stats_drift": stats_drift,
            "max_score_drift": max_score_drift,
            "mean_score_drift": mean_score_drift,
            "online_rank_inversions": leaderboard_pre.online_rank_inversions,
            "leaderboard_pre": leaderboard_pre,
            "integrity_ok": integrity_ok,
            "integrity_detail": integrity_detail,
            "affected_depots": tuple(sorted(event_depots)),
            "affected_shard_count": len({e.shard_id for e in bundle.events if e.shard_id}),
        }

    def adjudicate(
        self,
        run_id: str,
        bundle: ScenarioBundle,
        detection: Mapping[str, Any],
    ) -> ScopeDecision:
        cfg = self.config
        affected = tuple(detection["affected_depots"])
        affected_count = len(affected)
        total_depots = len({r.depot_id for r in bundle.truth_records}) or len(RECON_DEPOT_POOL)
        w_drift = float(detection["weight_drift"])
        s_drift = float(detection["max_score_drift"])
        stats_drift = float(detection["stats_drift"])
        inversions = int(detection["online_rank_inversions"])
        reproducible = bool(detection["integrity_ok"])

        escalation: list[str] = []
        # Naive small-step candidate: only the exact disturbed shards.
        targeted_eligible = (
            affected_count <= cfg.local_depot_limit
            and w_drift <= cfg.targeted_weight_drift
            and s_drift <= cfg.targeted_score_drift
            and reproducible
        )
        if targeted_eligible:
            scope = SCOPE_TARGETED_SHARD
            rationale = (
                f"波及仓数 {affected_count} ≤ 本地仓阈值 {cfg.local_depot_limit}，"
                f"权重最大漂移 {w_drift:.6f} ≤ {cfg.targeted_weight_drift}、"
                f"单槽分差 {s_drift:.6f} ≤ {cfg.targeted_score_drift}，台账摘要可复现；"
                "裁定仅对受扰仓片执行定点撤回/补传并一次性收敛，避免多批小修残留。"
            )
        else:
            reasons: list[str] = []
            if affected_count > cfg.local_depot_limit:
                reasons.append(f"波及仓数 {affected_count} 超过定点阈值 {cfg.local_depot_limit}")
                escalation.append(
                    f"TARGETED_SHARD 候选否决：波及仓 {affected_count}>{cfg.local_depot_limit}，"
                    "小步逐片修正会留下多批偏离"
                )
            if w_drift > cfg.targeted_weight_drift:
                reasons.append(f"权重漂移 {w_drift:.6f} 超过定点容差 {cfg.targeted_weight_drift}")
            if s_drift > cfg.targeted_score_drift:
                reasons.append(f"在线分差 {s_drift:.6f} 超过定点容差 {cfg.targeted_score_drift}")
            if not reproducible:
                reasons.append("审计台账摘要无法复现")

            depot_eligible = (
                affected_count <= cfg.wide_depot_limit
                and w_drift <= cfg.depot_weight_drift
                and s_drift <= cfg.depot_score_drift
                and reproducible
            )
            if depot_eligible and w_drift <= cfg.full_weight_drift and s_drift <= cfg.full_score_drift:
                scope = SCOPE_DEPOT_REBUILD
                rationale = (
                    "；".join(reasons) + "；漂移处于整仓重核区间且台账可复现，裁定对波及仓执行"
                    "整仓记录重核与规范分片重建，未波及仓以账本已验证分片为基，兼顾收敛与等待成本。"
                )
                escalation.append(
                    f"升级 DEPOT_REBUILD：波及仓 {affected_count}≤{cfg.wide_depot_limit} 且漂移处于整仓重核区间"
                )
            else:
                scope = SCOPE_FULL_REBASE
                if affected_count > cfg.wide_depot_limit:
                    reasons.append(f"波及仓数 {affected_count} 超过整仓阈值 {cfg.wide_depot_limit}")
                if w_drift > cfg.full_weight_drift:
                    reasons.append(f"权重漂移 {w_drift:.6f} 越过全盘红线 {cfg.full_weight_drift}")
                if s_drift > cfg.full_score_drift:
                    reasons.append(f"在线分差 {s_drift:.6f} 越过全盘红线 {cfg.full_score_drift}")
                if not reproducible:
                    reasons.append("台账不可复现，必须以权威日志全盘重核")
                rationale = (
                    "；".join(reasons) + "；裁定全盘历史重核基准复位：按权威修正日志全量规范重算"
                    "统计/权重/榜单并发布新检查点，旧漂移版本隔离留证。"
                )
                escalation.append("升级 FULL_REBASE：波及面或漂移越过整仓范围，局部/整仓无法保证多端精确吻合")

        # Replay breadth and cost estimate tied to the adjudicated scope.
        affected_set = set(affected)
        if scope == SCOPE_TARGETED_SHARD:
            replay_count = sum(e.record_count for e in bundle.events)
            verified_shards = len({e.shard_id for e in bundle.events if e.shard_id})
        elif scope == SCOPE_DEPOT_REBUILD:
            replay_count = sum(
                1 for r in bundle.truth_records if r.depot_id in affected_set
            )
            verified_shards = sum(1 for s in detection["canonical"].shards if s.depot_id in affected_set)
        else:
            replay_count = len(bundle.truth_records)
            verified_shards = len(detection["canonical"].shards)
        estimated_ms = 2.0 + replay_count * cfg.estimated_ms_per_record
        estimated_bytes = 2_000_000 + replay_count * cfg.estimated_bytes_per_record
        decision = ScopeDecision(
            run_id=run_id,
            scenario_id=bundle.scenario_id,
            scope=scope,
            scope_label_zh=SCOPE_LABELS_ZH[scope],
            affected_depot_count=affected_count,
            total_depot_count=total_depots,
            affected_shard_count=int(detection["affected_shard_count"]),
            disturbance_count=len(bundle.events),
            max_weight_abs_diff=round(w_drift, 12),
            max_stats_abs_diff=round(stats_drift, 12),
            max_score_abs_diff=round(s_drift, 8),
            mean_score_abs_diff=round(float(detection["mean_score_drift"]), 8),
            online_rank_inversions=inversions,
            leaderboard_digest_match=bool(detection["leaderboard_pre"].online_matches_canonical),
            ledger_reproducible=reproducible,
            replay_record_count=replay_count,
            verified_shard_count=verified_shards,
            estimated_duration_ms=round(estimated_ms, 3),
            estimated_peak_bytes=int(estimated_bytes),
            redline_duration_ok=estimated_ms <= cfg.max_verify_duration_ms,
            redline_memory_ok=estimated_bytes <= cfg.max_peak_bytes,
            rationale=rationale,
            thresholds={
                "local_depot_limit": cfg.local_depot_limit,
                "wide_depot_limit": cfg.wide_depot_limit,
                "targeted_weight_drift": cfg.targeted_weight_drift,
                "targeted_score_drift": cfg.targeted_score_drift,
                "depot_weight_drift": cfg.depot_weight_drift,
                "depot_score_drift": cfg.depot_score_drift,
                "full_weight_drift": cfg.full_weight_drift,
                "full_score_drift": cfg.full_score_drift,
                "max_verify_duration_ms": cfg.max_verify_duration_ms,
                "max_peak_bytes": cfg.max_peak_bytes,
            },
            escalation_history=tuple(escalation),
        )
        return decision

    # ----- execution + evidence ---------------------------------------------------

    def reconcile(
        self,
        bundle: ScenarioBundle,
        run_id: str,
        *,
        idempotency_key: str | None = None,
    ) -> ReconciliationReport:
        """Run the full adjudication → coordinated correction → verification → evidence flow."""
        cached_memory = self._memory_reports.get(run_id)
        if cached_memory is not None:
            return dataclasses.replace(cached_memory, replayed=True)
        cached_row = self.coordinator.ledger.get_reconcile_run(run_id)
        if cached_row is not None:
            report = report_from_dict(cached_row["report"])
            self._memory_reports[run_id] = report
            return dataclasses.replace(report, replayed=True)

        meter = _RedlineMeter.start()
        now = time.time()
        audit_records: list[AuditEvidenceRecord] = []
        alerts: list[AlertRecord] = []
        actions: list[CorrectionAction] = []
        prev_digest = ""
        seq = 0

        def add_audit(
            stage: str,
            action: str,
            *,
            scope: str = "",
            depot_ids: Sequence[str] = (),
            idem_key: str = "",
            input_digest: str = "",
            output_digest: str = "",
            before_digest: str = "",
            after_digest: str = "",
            detail: Mapping[str, Any] | None = None,
        ) -> AuditEvidenceRecord:
            nonlocal prev_digest, seq
            seq += 1
            audit_id = f"{run_id}:audit:{seq:03d}"
            event_payload = {
                "audit_id": audit_id, "run_id": run_id, "seq": seq, "stage": stage,
                "action": action, "scope": scope, "depot_ids": sorted(depot_ids),
                "idem_key": idem_key, "prev_digest": prev_digest,
                "input_digest": input_digest, "output_digest": output_digest,
                "before_digest": before_digest, "after_digest": after_digest,
                "detail": dict(detail or {}),
            }
            event_digest = sha256_hex(prev_digest + canonical_json(event_payload))[:32]
            record = AuditEvidenceRecord(
                audit_id=audit_id, run_id=run_id, seq=seq, stage=stage, action=action,
                scope=scope, depot_ids=tuple(sorted(depot_ids)), idem_key=idem_key,
                prev_digest=prev_digest, event_digest=event_digest,
                input_digest=input_digest, output_digest=output_digest,
                before_digest=before_digest, after_digest=after_digest,
                detail=dict(detail or {}),
            )
            self.coordinator.ledger.append_audit_event(
                audit_id=audit_id, run_id=run_id, seq=seq, stage=stage, action=action,
                scope=scope, depot_ids=record.depot_ids, idem_key=idem_key,
                prev_digest=prev_digest, event_digest=event_digest,
                input_digest=input_digest, output_digest=output_digest,
                before_digest=before_digest, after_digest=after_digest, detail=record.detail,
                ts=now,
            )
            audit_records.append(record)
            prev_digest = event_digest
            return record

        def add_alert(severity: str, code: str, title: str, *, depot_id: str = "",
                       message: str = "", metrics: Mapping[str, Any] | None = None,
                       evidence_ref: str = "", status: str = "OPEN") -> AlertRecord:
            alert_id = f"{run_id}:alert:{code}:{depot_id or 'ALL'}:{len(alerts) + 1:02d}"
            record = AlertRecord(
                alert_id=alert_id, run_id=run_id, severity=severity, code=code,
                depot_id=depot_id, title=title, message=message, metrics=dict(metrics or {}),
                evidence_ref=evidence_ref or run_id, status=status,
            )
            self.coordinator.ledger.append_alert(
                alert_id=alert_id, run_id=run_id, severity=severity, code=code, title=title,
                message=message, depot_id=depot_id, metrics=record.metrics,
                evidence_ref=record.evidence_ref, status=status, ts=now,
            )
            alerts.append(record)
            return record

        add_audit(
            "RUN_STARTED", "reconciliation_started",
            detail={"scenario_id": bundle.scenario_id, "variant": bundle.variant, "seed": bundle.seed,
                    "truth_records": len(bundle.truth_records), "events": len(bundle.events),
                    "config": dataclasses.asdict(self.config)},
            input_digest=digest16(canonical_json(bundle.spec)),
        )

        # 1) Detect deviation against the historical re-baseline.
        detection = self._detect(bundle)
        before_rule = detection["before_rule"]
        canonical = detection["canonical"]
        add_audit(
            "DETECTION", "deviation_quantified",
            depot_ids=detection["affected_depots"],
            input_digest=canonical.digest,
            output_digest=digest16(canonical_json({
                "weight_drift": detection["weight_drift"],
                "stats_drift": detection["stats_drift"],
                "max_score_drift": detection["max_score_drift"],
                "inversions": detection["online_rank_inversions"],
                "integrity_ok": detection["integrity_ok"],
            })),
            before_digest=rule_content_digest(before_rule),
            detail={"weight_l2": detection["weight_l2"], "integrity": detection["integrity_detail"]},
        )

        # 2) Adjudicate scope by affected depot count and drift.
        decision = self.adjudicate(run_id, bundle, detection)
        add_audit(
            "SCOPE_ADJUDICATION", "scope_adjudicated", scope=decision.scope,
            depot_ids=detection["affected_depots"],
            output_digest=digest16(canonical_json(dataclasses.asdict(decision))),
            detail={"rationale": decision.rationale,
                    "escalation_history": list(decision.escalation_history)},
        )

        # 3) Coordinated correction chain.
        rev = self.coordinator.ledger.get_current_lock_rev()
        for evt in bundle.events:
            if evt.kind != EVENT_SHARD_RETRACT or not evt.shard_id:
                continue
            action_id = f"{run_id}:action:retract:{evt.event_id}"
            idem_key = idempotency_key or f"{run_id}:retract:{evt.event_id}"
            before_digest = rule_content_digest(self.coordinator.ledger.get_active_rule())
            try:
                result = self.coordinator.retract_shard(
                    evt.shard_id, expected_lock_rev=rev, idempotency_key=idem_key
                )
                rev = result.new_lock_rev
                after_rule = result.rule
                action = CorrectionAction(
                    action_id=action_id, kind="SHARD_RETRACT_EXECUTED", target=evt.shard_id,
                    depot_id=evt.depot_id, status="APPLIED",
                    ledger_version=after_rule.norm_version, lock_rev=result.new_lock_rev,
                    idempotency_key=idem_key,
                    detail_digest=digest16(f"{evt.event_id}:{evt.digest}"),
                    message=f"撤回延迟曝光分片 {evt.shard_id}（{evt.note}）",
                )
                actions.append(action)
                add_audit(
                    "SHARD_WITHDRAWAL", "retract_depot_shard", scope=decision.scope,
                    depot_ids=[evt.depot_id], idem_key=idem_key,
                    input_digest=evt.digest, output_digest=digest16(result.rule.note or evt.shard_id),
                    before_digest=before_digest, after_digest=rule_content_digest(after_rule),
                    detail={"event_id": evt.event_id, "shard_id": evt.shard_id,
                            "retracted_shard_id": result.retracted_shard_id},
                )
            except LedgerError as exc:
                action = CorrectionAction(
                    action_id=action_id, kind="SHARD_RETRACT_SKIPPED", target=evt.shard_id,
                    depot_id=evt.depot_id, status="SKIPPED", ledger_version=None, lock_rev=rev,
                    idempotency_key=idem_key, detail_digest=digest16(str(exc)),
                    message=f"分片不可撤回（可能已处理）：{exc}",
                )
                actions.append(action)
                add_audit(
                    "SHARD_WITHDRAWAL", "retract_shard_skipped", scope=decision.scope,
                    depot_ids=[evt.depot_id], idem_key=idem_key,
                    before_digest=before_digest, detail={"error": str(exc)},
                )

        # Build the canonical checkpoint stamped onto the current active version pre-publish.
        active_now = self.coordinator.ledger.get_active_rule()
        target_ver = active_now.norm_version
        stats_for_publish = dataclasses.replace(canonical.stats, norm_version=target_ver)
        weights_for_publish = dataclasses.replace(canonical.weights, norm_version=target_ver)
        publish_idem = f"{run_id}:rebase-publish"
        publish_result = self.coordinator.ledger.publish_reconciled_checkpoint(
            expected_lock_rev=rev,
            idempotency_key=publish_idem,
            stats_snapshot=stats_for_publish,
            weight_snapshot=weights_for_publish,
            shards=canonical.shards,
            run_id=run_id,
            scope=decision.scope,
            note=f"reconcile:{run_id}:{decision.scope}",
            fence=self.coordinator.fence,
        )
        rev = publish_result.new_lock_rev
        corrected_rule = self.coordinator.ledger.get_active_rule()
        corrected_digest = rule_content_digest(corrected_rule)
        canonical_shard_ids = tuple(publish_result.committed_shard_ids)
        actions.append(
            CorrectionAction(
                action_id=f"{run_id}:action:rebase-publish", kind="CANONICAL_REBASE_PUBLISHED",
                target=f"norm_version={publish_result.rule.norm_version}", depot_id="ALL",
                status="APPLIED", ledger_version=publish_result.rule.norm_version,
                lock_rev=publish_result.new_lock_rev, idempotency_key=publish_idem,
                detail_digest=canonical.digest,
                message=f"发布{decision.scope}纠偏基准，规范分片 {len(canonical_shard_ids)} 个",
            )
        )
        add_audit(
            "REBASE_PUBLISH", "publish_reconciled_checkpoint", scope=decision.scope,
            depot_ids=detection["affected_depots"],
            idem_key=publish_idem, input_digest=canonical.digest,
            output_digest=digest16(canonical_json(list(canonical_shard_ids))),
            before_digest=rule_content_digest(active_now), after_digest=corrected_digest,
            detail={"new_norm_version": publish_result.rule.norm_version,
                    "new_lock_rev": publish_result.new_lock_rev,
                    "canonical_shard_ids": list(canonical_shard_ids),
                    "backfill_event_ids": [e.event_id for e in bundle.events
                                           if e.kind in (EVENT_CLICK_BATCH_BACKFILL, EVENT_SHARD_BACKFILL)]},
        )

        # Record explicit backfill linkage actions (their records ride the canonical shards).
        canonical_shard_id_by_depot = {shard.depot_id: shard.shard_id for shard in canonical.shards}
        for evt in bundle.events:
            if evt.kind not in (EVENT_CLICK_BATCH_BACKFILL, EVENT_SHARD_BACKFILL):
                continue
            linked_shard_id = canonical_shard_id_by_depot.get(evt.depot_id)
            action = CorrectionAction(
                action_id=f"{run_id}:action:backfill:{evt.event_id}", kind="BACKFILL_LINKED",
                target=evt.batch_id or evt.event_id, depot_id=evt.depot_id, status="INCLUDED_IN_REBASE",
                ledger_version=publish_result.rule.norm_version, lock_rev=publish_result.new_lock_rev,
                idempotency_key=publish_idem, detail_digest=evt.digest,
                message=f"补传批 {evt.batch_id or evt.event_id}（{evt.record_count} 条）并入规范分片 {linked_shard_id}",
            )
            actions.append(action)
            add_audit(
                "BACKFILL_LINKAGE", "backfill_merged_into_rebase", scope=decision.scope,
                depot_ids=[evt.depot_id], idem_key=publish_idem, input_digest=evt.digest,
                output_digest=digest16(canonical_json([linked_shard_id])),
                detail={"event_id": evt.event_id, "batch_id": evt.batch_id,
                        "record_count": evt.record_count, "click_count": evt.click_count,
                        "arrival_seq": evt.arrival_seq},
            )

        # 4) Three-end leaderboard verification after correction.
        reconciled_scores, reconciled_probs = self.score_against_rule(corrected_rule, bundle.truth_records)
        leaderboard = self.build_leaderboard(
            bundle.truth_records, detection["online_scores"], canonical,
            reconciled_scores, reconciled_probs,
        )
        post_integrity_ok, post_integrity_detail = self.check_ledger_reproducibility()
        weight_reload_diff = _max_abs_diff(corrected_rule.weights.weights, canonical.weights.weights)
        add_audit(
            "LEADERBOARD_VERIFY", "multi_end_leaderboard_parity", scope=decision.scope,
            output_digest=digest16(canonical_json({"canonical": leaderboard.canonical_digest,
                                    "reconciled": leaderboard.reconciled_digest,
                                    "online": leaderboard.online_digest})),
            after_digest=corrected_digest,
            detail={"reconciled_matches_canonical": leaderboard.reconciled_matches_canonical,
                    "max_reconciled_score_diff": leaderboard.max_reconciled_score_diff,
                    "reconciled_rank_inversions": leaderboard.reconciled_rank_inversions,
                    "online_rank_inversions": leaderboard.online_rank_inversions,
                    "weight_reload_diff": weight_reload_diff,
                    "post_integrity": post_integrity_detail},
        )

        # 5) Alerts (downstream warning linkage).
        for evt in bundle.events:
            if evt.kind == EVENT_SHARD_RETRACT:
                add_alert(
                    SEVERITY_WARN, "SHARD_WITHDRAWN", f"中心仓 {evt.depot_id} 延迟曝光分片已撤回",
                    depot_id=evt.depot_id,
                    message=f"分片 {evt.shard_id}（事件 {evt.event_id}，{evt.record_count} 条曝光）纳入本次联动纠偏",
                    metrics={"shard_id": evt.shard_id, "record_count": evt.record_count,
                             "arrival_seq": evt.arrival_seq},
                    evidence_ref=f"{run_id}:{evt.event_id}",
                )
            elif evt.kind == EVENT_CLICK_BATCH_BACKFILL:
                add_alert(
                    SEVERITY_WARN, "OUT_OF_ORDER_BACKFILL", f"中心仓 {evt.depot_id} 乱序补传点击批已归并",
                    depot_id=evt.depot_id,
                    message=f"补传批 {evt.batch_id or evt.event_id}（{evt.record_count} 条，点击 {evt.click_count}）按规范键序重核",
                    metrics={"batch_id": evt.batch_id, "record_count": evt.record_count,
                             "click_count": evt.click_count, "arrival_seq": evt.arrival_seq},
                    evidence_ref=f"{run_id}:{evt.event_id}",
                )
            else:  # EVENT_SHARD_BACKFILL — rushed small-step correction batch
                add_alert(
                    SEVERITY_WARN, "SMALL_STEP_PATCH_CONSOLIDATED",
                    f"中心仓 {evt.depot_id} 小步速修正批已并入统一纠偏",
                    depot_id=evt.depot_id,
                    message=f"修正批 {evt.batch_id or evt.event_id}（{evt.record_count} 条）不再单独留批，由本次裁定一次性收敛",
                    metrics={"batch_id": evt.batch_id, "record_count": evt.record_count,
                             "click_count": evt.click_count, "arrival_seq": evt.arrival_seq},
                    evidence_ref=f"{run_id}:{evt.event_id}",
                )
        if detection["weight_drift"] > self.config.full_weight_drift:
            add_alert(SEVERITY_CRITICAL, "RANK_WEIGHT_DIVERGENCE", "精排权重背离历史重核基准（超全盘红线）",
                      message=f"权重最大分量漂移 {detection['weight_drift']:.6f}",
                      metrics={"max_weight_abs_diff": detection["weight_drift"],
                               "l2": detection["weight_l2"], "threshold": self.config.full_weight_drift})
        elif detection["weight_drift"] > self.config.targeted_weight_drift:
            add_alert(SEVERITY_WARN, "RANK_WEIGHT_DRIFT", "精排权重与历史重核基准存在漂移",
                      message=f"权重最大分量漂移 {detection['weight_drift']:.6f}",
                      metrics={"max_weight_abs_diff": detection["weight_drift"],
                               "threshold": self.config.targeted_weight_drift})
        if leaderboard.online_rank_inversions > 0:
            add_alert(SEVERITY_WARN, "LEADERBOARD_RANK_DRIFT", "下游榜单排序与重核基准不一致",
                      message=f"漂移在线榜单相对规范榜单存在 {leaderboard.online_rank_inversions} 对逆序",
                      metrics={"rank_inversions": leaderboard.online_rank_inversions,
                               "online_digest": leaderboard.online_digest,
                               "canonical_digest": leaderboard.canonical_digest})
        if not detection["integrity_ok"]:
            add_alert(SEVERITY_CRITICAL, "AUDIT_LEDGER_UNREPRODUCIBLE", "审计台账/回退记录摘要无法复现",
                      metrics=detection["integrity_detail"])
        add_alert(
            SEVERITY_INFO if decision.scope != SCOPE_FULL_REBASE else SEVERITY_WARN,
            f"SCOPE_{decision.scope}", f"纠偏范围裁定：{decision.scope_label_zh}",
            message=decision.rationale,
            metrics={"affected_depot_count": decision.affected_depot_count,
                     "replay_record_count": decision.replay_record_count,
                     "estimated_duration_ms": decision.estimated_duration_ms},
            evidence_ref=run_id,
        )

        # 6) Red lines measured over the whole校核 window.
        redlines = meter.finish(self.config)
        if not redlines.passed:
            add_alert(SEVERITY_CRITICAL, "REDLINE_BREACH", "重卡校核时长/峰值内存越过现网红线",
                      metrics=dataclasses.asdict(redlines))
        add_audit(
            "REDLINE_GUARD", "redlines_measured", scope=decision.scope,
            output_digest=digest16(canonical_json(dataclasses.asdict(redlines))),
            detail=dataclasses.asdict(redlines),
        )

        convergence_passed = bool(leaderboard.reconciled_matches_canonical) and weight_reload_diff <= self.config.parity_tolerance
        multi_end_consistent = bool(convergence_passed and leaderboard.reconciled_digest == leaderboard.canonical_digest)
        ledger_reproducible_after = bool(post_integrity_ok)

        # 7) Final completion audit event (chain head is part of the report evidence).
        add_audit(
            "RUN_COMPLETED", "reconciliation_completed", scope=decision.scope,
            depot_ids=detection["affected_depots"],
            input_digest=canonical.digest, output_digest=leaderboard.reconciled_digest,
            before_digest=rule_content_digest(before_rule), after_digest=corrected_digest,
            detail={"convergence_passed": convergence_passed,
                    "multi_end_consistent": multi_end_consistent,
                    "redlines_passed": redlines.passed,
                    "ledger_reproducible_after": ledger_reproducible_after,
                    "audit_event_count": len(audit_records) + 1},
        )

        # Verify the persisted hash chain independently from the SQLite ledger.
        chain_valid = self._verify_chain_from_ledger(run_id, audit_records)

        report = ReconciliationReport(
            run_id=run_id,
            scenario_id=bundle.scenario_id,
            created_at=now,
            success=bool(convergence_passed and multi_end_consistent and redlines.passed
                         and chain_valid and ledger_reproducible_after),
            convergence_passed=convergence_passed,
            multi_end_consistent=multi_end_consistent,
            redlines_passed=redlines.passed,
            decision=decision,
            deviations=detection["deviations"],
            actions=tuple(actions),
            leaderboard=leaderboard,
            alerts=tuple(alerts),
            audit_chain=tuple(audit_records),
            audit_chain_valid=chain_valid,
            redlines=redlines,
            baseline_digest=canonical.digest,
            drifted_digest=leaderboard.online_digest,
            corrected_digest=leaderboard.reconciled_digest,
            final_active_version=corrected_rule.norm_version,
            final_lock_rev=corrected_rule.lock_rev,
            ledger_reproducible=ledger_reproducible_after,
            replayed=False,
            db_path=str(getattr(self.coordinator.ledger, "db_path", ":memory:")),
            summary={
                "variant": bundle.variant,
                "scenario_id": bundle.scenario_id,
                "scope": decision.scope,
                "scope_label_zh": decision.scope_label_zh,
                "affected_depots": list(detection["affected_depots"]),
                "affected_depot_count": decision.affected_depot_count,
                "total_depot_count": decision.total_depot_count,
                "disturbance_count": decision.disturbance_count,
                "truth_record_count": len(bundle.truth_records),
                "replay_record_count": decision.replay_record_count,
                "weight_drift_before": detection["weight_drift"],
                "score_drift_before_max": detection["max_score_drift"],
                "online_rank_inversions_before": leaderboard.online_rank_inversions,
                "reconciled_rank_inversions": leaderboard.reconciled_rank_inversions,
                "max_reconciled_score_diff": leaderboard.max_reconciled_score_diff,
                "weight_reload_diff": weight_reload_diff,
                "alert_counts": _count_alerts(alerts),
                "audit_event_count": len(audit_records),
                "action_count": len(actions),
                "duration_ms": redlines.duration_ms,
                "peak_bytes": redlines.peak_bytes,
                "redline_limits": {
                    "max_verify_duration_ms": redlines.duration_limit_ms,
                    "max_peak_bytes": redlines.memory_limit_bytes,
                },
                "baseline_version": bundle.baseline_version,
                "final_active_version": corrected_rule.norm_version,
            },
        )
        self._memory_reports[run_id] = report
        report_dict = report_to_dict(report)
        report_digest = digest16(canonical_json(report_dict))
        self.coordinator.ledger.save_reconcile_run(
            run_id=run_id, scenario_id=bundle.scenario_id, scope=decision.scope,
            report_json=canonical_json(report_dict), report_digest=report_digest,
            idem_key=idempotency_key or f"{run_id}:run", ts=now,
        )
        return report

    # ----- chain verification -----------------------------------------------------

    def _verify_chain_from_ledger(self, run_id: str, records: Sequence[AuditEvidenceRecord]) -> bool:
        rows = self.coordinator.ledger.list_audit_events(run_id)
        if len(rows) != len(records):
            return False
        prev = ""
        for idx, (row, rec) in enumerate(zip(rows, records), start=1):
            if row["seq"] != idx or row["audit_id"] != rec.audit_id:
                return False
            payload = {
                "audit_id": rec.audit_id, "run_id": rec.run_id, "seq": rec.seq,
                "stage": rec.stage, "action": rec.action, "scope": rec.scope,
                "depot_ids": sorted(rec.depot_ids), "idem_key": rec.idem_key,
                "prev_digest": prev, "input_digest": rec.input_digest,
                "output_digest": rec.output_digest, "before_digest": rec.before_digest,
                "after_digest": rec.after_digest, "detail": dict(rec.detail),
            }
            expected = sha256_hex(prev + canonical_json(payload))[:32]
            if expected != rec.event_digest or row["event_digest"] != rec.event_digest:
                return False
            prev = rec.event_digest
        return True

    # ----- generic custom-stream entry --------------------------------------------

    def reconcile_stream(
        self,
        records: Sequence[DepotSearchImpression | Mapping[str, Any]],
        events: Sequence[DisturbanceEvent],
        run_id: str,
        scenario_id: str = "custom-stream",
    ) -> ReconciliationReport:
        """Reconcile a caller-supplied authoritative corrected stream and event list."""
        coerced = tuple(self._canon_ingest.coerce_record(r) for r in records)
        bundle = ScenarioBundle(
            scenario_id=scenario_id, variant="custom", seed=0, truth_records=coerced,
            events=tuple(events), baseline_version=1, baseline_lock_rev=1,
            incident_versions=(), spec={"custom": True},
        )
        return self.reconcile(bundle, run_id)


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------


def _count_alerts(alerts: Sequence[AlertRecord]) -> dict[str, int]:
    counts = {"INFO": 0, "WARN": 0, "CRITICAL": 0}
    for alert in alerts:
        counts[alert.severity] = counts.get(alert.severity, 0) + 1
    return counts


def math_sqrt_sum_sq(values: Sequence[float]) -> float:
    import math

    return math.sqrt(sum(v * v for v in values))


def report_to_dict(report: ReconciliationReport) -> dict[str, Any]:
    return dataclasses.asdict(report)


def report_from_dict(data: Mapping[str, Any]) -> ReconciliationReport:
    """Reconstruct a ReconciliationReport from the persisted JSON form."""
    d = dict(data)
    decision = ScopeDecision(**dict(d["decision"]))
    deviations = tuple(DepotDeviation(**dict(x)) for x in d["deviations"])
    actions = tuple(CorrectionAction(**dict(x)) for x in d["actions"])
    lb_data = dict(d["leaderboard"])
    lb_data["rows"] = tuple(LeaderboardRow(**dict(x)) for x in lb_data["rows"])
    leaderboard = LeaderboardReport(**lb_data)
    alerts = tuple(AlertRecord(**dict(x)) for x in d["alerts"])
    chain = tuple(AuditEvidenceRecord(**dict(x)) for x in d["audit_chain"])
    redlines = RedlineReport(**dict(d["redlines"]))
    return ReconciliationReport(
        run_id=str(d["run_id"]), scenario_id=str(d["scenario_id"]),
        created_at=float(d["created_at"]), success=bool(d["success"]),
        convergence_passed=bool(d["convergence_passed"]),
        multi_end_consistent=bool(d["multi_end_consistent"]),
        redlines_passed=bool(d["redlines_passed"]),
        decision=decision, deviations=deviations, actions=actions,
        leaderboard=leaderboard, alerts=alerts, audit_chain=chain,
        audit_chain_valid=bool(d["audit_chain_valid"]), redlines=redlines,
        baseline_digest=str(d["baseline_digest"]), drifted_digest=str(d["drifted_digest"]),
        corrected_digest=str(d["corrected_digest"]),
        final_active_version=int(d["final_active_version"]),
        final_lock_rev=int(d["final_lock_rev"]),
        ledger_reproducible=bool(d["ledger_reproducible"]),
        replayed=bool(d.get("replayed", False)), db_path=str(d.get("db_path", ":memory:")),
        summary=dict(d.get("summary", {})),
    )


# ---------------------------------------------------------------------------
# One-shot runner used by the CLI and HTTP layer
# ---------------------------------------------------------------------------


def run_incident_reconciliation(
    db_path: str = ":memory:",
    variant: str = "mixed",
    seed: int = DEFAULT_SEED,
    core_per_depot: int = 12,
    run_id: str | None = None,
    config: ReconcileConfig | None = None,
    coordinator: Any | None = None,
) -> tuple[ReconciliationReport, Any, bool]:
    """Build the deterministic incident on a coordinator and run reconciliation.

    Returns ``(report, coordinator, owned)``; callers that created the coordinator must
    close it when ``owned`` is True.
    """
    owned = coordinator is None
    if owned:
        from truckpart_rank_norm.coordinator import RankNormCoordinator

        coordinator = RankNormCoordinator(db_path=str(db_path))
    cfg = config or ReconcileConfig()
    service = ReconciliationService(coordinator, cfg)
    bundle = build_incident_scenario(
        coordinator, variant=variant, seed=seed, core_per_depot=core_per_depot
    )
    rid = run_id or f"{cfg.reconcile_run_prefix}-{bundle.scenario_id}"
    report = service.reconcile(bundle, rid)
    return report, coordinator, owned
