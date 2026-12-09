"""Data contracts for depot shard withdraw/backfill reconciliation and scope adjudication."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from truckpart_rank_norm.depot_sku_ingest.contracts import DepotSearchImpression

# ---------------------------------------------------------------------------
# Disturbance taxonomy (仓片撤回 / 延迟曝光分片 / 乱序补传点击批)
# ---------------------------------------------------------------------------

EVENT_SHARD_RETRACT = "SHARD_RETRACT"
EVENT_DELAYED_EXPOSURE = "DELAYED_EXPOSURE"
EVENT_SHARD_BACKFILL = "SHARD_BACKFILL"
EVENT_CLICK_BATCH_BACKFILL = "CLICK_BATCH_BACKFILL"

DISTURBANCE_KINDS: frozenset[str] = frozenset(
    {
        EVENT_SHARD_RETRACT,
        EVENT_DELAYED_EXPOSURE,
        EVENT_SHARD_BACKFILL,
        EVENT_CLICK_BATCH_BACKFILL,
    }
)

# ---------------------------------------------------------------------------
# Correction scope tiers (系统权衡波及仓数裁定纠偏范围)
# ---------------------------------------------------------------------------

SCOPE_TARGETED_SHARD = "TARGETED_SHARD"
SCOPE_DEPOT_REBUILD = "DEPOT_REBUILD"
SCOPE_FULL_REBASE = "FULL_REBASE"

SCOPE_ORDER: tuple[str, ...] = (
    SCOPE_TARGETED_SHARD,
    SCOPE_DEPOT_REBUILD,
    SCOPE_FULL_REBASE,
)

SCOPE_LABELS_ZH: dict[str, str] = {
    SCOPE_TARGETED_SHARD: "仓片级定点纠偏",
    SCOPE_DEPOT_REBUILD: "波及仓整仓重核",
    SCOPE_FULL_REBASE: "全盘历史重核基准复位",
}

SEVERITY_INFO = "INFO"
SEVERITY_WARN = "WARN"
SEVERITY_CRITICAL = "CRITICAL"

ALERT_OPEN = "OPEN"
ALERT_RESOLVED = "RESOLVED"


class ReconcileError(ValueError):
    """Raised when reconciliation inputs or adjudication invariants are invalid."""


@dataclass(frozen=True)
class ReconcileConfig:
    """Thresholds and production red lines for scope adjudication and verification."""

    # Affected-depot count boundaries (权衡波及仓数)
    local_depot_limit: int = 2
    wide_depot_limit: int = 4
    # Drift tolerances that keep a narrower scope eligible
    targeted_weight_drift: float = 0.05
    targeted_score_drift: float = 0.12
    depot_weight_drift: float = 0.12
    depot_score_drift: float = 0.30
    # Beyond these deviations the only safe scope is a full historical re-baseline
    full_weight_drift: float = 0.15
    full_score_drift: float = 0.50
    # Multi-end numerical agreement
    parity_tolerance: float = 1e-9
    # Production red lines (现网红线): verification wall time and traced peak memory
    max_verify_duration_ms: float = 8000.0
    max_peak_bytes: int = 256 * 1024 * 1024
    # Cost estimates used by the planner before execution
    estimated_ms_per_record: float = 0.45
    estimated_bytes_per_record: int = 4096
    reconcile_run_prefix: str = "recon"

    def validate(self) -> None:
        if self.local_depot_limit < 1:
            raise ReconcileError("local_depot_limit must be >= 1")
        if self.wide_depot_limit < self.local_depot_limit:
            raise ReconcileError("wide_depot_limit must be >= local_depot_limit")
        for name in (
            "targeted_weight_drift", "targeted_score_drift",
            "depot_weight_drift", "depot_score_drift",
            "full_weight_drift", "full_score_drift",
            "parity_tolerance", "max_verify_duration_ms",
            "estimated_ms_per_record",
        ):
            if float(getattr(self, name)) <= 0.0:
                raise ReconcileError(f"{name} must be strictly positive")
        if not (self.targeted_weight_drift <= self.depot_weight_drift <= self.full_weight_drift):
            raise ReconcileError("weight drift thresholds must be ordered targeted <= depot <= full")
        if not (self.targeted_score_drift <= self.depot_score_drift <= self.full_score_drift):
            raise ReconcileError("score drift thresholds must be ordered targeted <= depot <= full")
        if self.max_peak_bytes <= 0:
            raise ReconcileError("max_peak_bytes must be positive")
        if self.estimated_bytes_per_record <= 0:
            raise ReconcileError("estimated_bytes_per_record must be positive")

    @classmethod
    def from_mapping(cls, data: dict[str, Any] | None) -> "ReconcileConfig":
        """Build a config from ``config/defaults.json`` style snake_case keys."""
        if not data:
            return cls()
        known = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        kwargs: dict[str, Any] = {}
        key_aliases = {
            "reconcile_local_depot_limit": "local_depot_limit",
            "reconcile_wide_depot_limit": "wide_depot_limit",
            "reconcile_targeted_weight_drift": "targeted_weight_drift",
            "reconcile_targeted_score_drift": "targeted_score_drift",
            "reconcile_depot_weight_drift": "depot_weight_drift",
            "reconcile_depot_score_drift": "depot_score_drift",
            "reconcile_full_weight_drift": "full_weight_drift",
            "reconcile_full_score_drift": "full_score_drift",
            "reconcile_parity_tolerance": "parity_tolerance",
            "reconcile_max_duration_ms": "max_verify_duration_ms",
            "reconcile_max_peak_bytes": "max_peak_bytes",
            "reconcile_estimated_ms_per_record": "estimated_ms_per_record",
            "reconcile_estimated_bytes_per_record": "estimated_bytes_per_record",
        }
        for raw_key, value in data.items():
            key = key_aliases.get(str(raw_key), str(raw_key))
            if key in known:
                kwargs[key] = value
        cfg = cls(**kwargs)
        cfg.validate()
        return cfg


@dataclass(frozen=True)
class DisturbanceEvent:
    """One warehouse shard withdrawal or out-of-order backfill disturbance."""

    event_id: str
    kind: str
    depot_id: str
    arrival_seq: int
    event_ts: int
    shard_id: str | None = None
    batch_id: str | None = None
    record_keys: tuple[str, ...] = ()
    record_count: int = 0
    click_count: int = 0
    digest: str = ""
    note: str = ""
    records: tuple[DepotSearchImpression, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if self.kind not in DISTURBANCE_KINDS:
            raise ReconcileError(f"unknown disturbance kind: {self.kind}")
        if self.arrival_seq < 0:
            raise ReconcileError("arrival_seq must be >= 0")


@dataclass(frozen=True)
class DepotDeviation:
    """Quantified deviation of one central depot between online state and re-baseline."""

    depot_id: str
    affected: bool
    disturbance_kinds: tuple[str, ...]
    event_ids: tuple[str, ...]
    ledger_shard_ids: tuple[str, ...]
    canonical_shard_digest: str
    applied_shard_digest: str | None
    stats_max_abs_diff: float
    score_max_abs_diff: float
    score_mean_abs_diff: float
    rank_inversions: int
    rank_compared: int
    severity: str


@dataclass(frozen=True)
class ScopeDecision:
    """Adjudicated correction scope with the weighing rationale and cost estimate."""

    run_id: str
    scenario_id: str
    scope: str
    scope_label_zh: str
    affected_depot_count: int
    total_depot_count: int
    affected_shard_count: int
    disturbance_count: int
    max_weight_abs_diff: float
    max_stats_abs_diff: float
    max_score_abs_diff: float
    mean_score_abs_diff: float
    online_rank_inversions: int
    leaderboard_digest_match: bool
    ledger_reproducible: bool
    replay_record_count: int
    verified_shard_count: int
    estimated_duration_ms: float
    estimated_peak_bytes: int
    redline_duration_ok: bool
    redline_memory_ok: bool
    rationale: str
    thresholds: dict[str, float | int]
    escalation_history: tuple[str, ...] = ()


@dataclass(frozen=True)
class LeaderboardRow:
    """One ranked slot in a downstream query leaderboard across the three ends."""

    query_id: str
    rank: int
    slot_idx: int
    depot_id: str
    sku_code: str
    online_score: float
    canonical_score: float
    reconciled_score: float
    click_prob: float
    online_rank: int
    reconciled_rank: int


@dataclass(frozen=True)
class LeaderboardReport:
    """Triple-end leaderboard alignment: drifted online, canonical re-baseline, reconciled."""

    query_ids: tuple[str, ...]
    rows: tuple[LeaderboardRow, ...]
    online_digest: str
    canonical_digest: str
    reconciled_digest: str
    online_matches_canonical: bool
    reconciled_matches_canonical: bool
    max_online_score_diff: float
    max_reconciled_score_diff: float
    online_rank_inversions: int
    reconciled_rank_inversions: int
    tolerance: float


@dataclass(frozen=True)
class AlertRecord:
    """Downstream warning emitted by the reconciliation linkage."""

    alert_id: str
    run_id: str
    severity: str
    code: str
    depot_id: str
    title: str
    message: str
    metrics: dict[str, Any]
    evidence_ref: str
    status: str = ALERT_OPEN


@dataclass(frozen=True)
class AuditEvidenceRecord:
    """One hash-chained audit ledger entry with before/after digests."""

    audit_id: str
    run_id: str
    seq: int
    stage: str
    action: str
    scope: str
    depot_ids: tuple[str, ...]
    idem_key: str
    prev_digest: str
    event_digest: str
    input_digest: str
    output_digest: str
    before_digest: str
    after_digest: str
    detail: dict[str, Any]


@dataclass(frozen=True)
class CorrectionAction:
    """One executed ledger-linked correction step (withdrawal / backfill publish)."""

    action_id: str
    kind: str
    target: str
    depot_id: str
    status: str
    ledger_version: int | None
    lock_rev: int | None
    idempotency_key: str
    detail_digest: str
    message: str


@dataclass(frozen=True)
class RedlineReport:
    """Measured verification duration and peak memory against production red lines."""

    duration_ms: float
    peak_bytes: int
    duration_limit_ms: float
    memory_limit_bytes: int
    duration_margin_ms: float
    memory_margin_bytes: int
    passed: bool


@dataclass(frozen=True)
class ReconciliationReport:
    """Top-level end-to-end result linking shard withdraw/backfill to all downstream ends."""

    run_id: str
    scenario_id: str
    created_at: float
    success: bool
    convergence_passed: bool
    multi_end_consistent: bool
    redlines_passed: bool
    decision: ScopeDecision
    deviations: tuple[DepotDeviation, ...]
    actions: tuple[CorrectionAction, ...]
    leaderboard: LeaderboardReport
    alerts: tuple[AlertRecord, ...]
    audit_chain: tuple[AuditEvidenceRecord, ...]
    audit_chain_valid: bool
    redlines: RedlineReport
    baseline_digest: str
    drifted_digest: str
    corrected_digest: str
    final_active_version: int
    final_lock_rev: int
    ledger_reproducible: bool
    replayed: bool
    db_path: str
    summary: dict[str, Any]
