"""Depot shard withdraw/backfill reconciliation with scope adjudication and downstream linkage.

Public entry points:

- :class:`ReconciliationService` — detection, scope adjudication, coordinated correction,
  triple-end leaderboard parity, alerts, hash-chained audit evidence and red-line metering.
- :func:`build_incident_scenario` / :func:`run_incident_reconciliation` — deterministic
  end-to-end incident replay used by the CLI and HTTP API.
- All contracts in :mod:`truckpart_rank_norm.reconciliation.contracts`.
"""

from .contracts import (
    EVENT_CLICK_BATCH_BACKFILL,
    EVENT_DELAYED_EXPOSURE,
    EVENT_SHARD_BACKFILL,
    EVENT_SHARD_RETRACT,
    SCOPE_DEPOT_REBUILD,
    SCOPE_FULL_REBASE,
    SCOPE_LABELS_ZH,
    SCOPE_ORDER,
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
from .service import (
    RECON_DEPOT_POOL,
    SCENARIO_VARIANTS,
    ScenarioBundle,
    ReconciliationService,
    build_incident_scenario,
    report_from_dict,
    report_to_dict,
    run_incident_reconciliation,
)

__all__ = [
    # taxonomy / scope constants
    "EVENT_CLICK_BATCH_BACKFILL",
    "EVENT_DELAYED_EXPOSURE",
    "EVENT_SHARD_BACKFILL",
    "EVENT_SHARD_RETRACT",
    "SCOPE_DEPOT_REBUILD",
    "SCOPE_FULL_REBASE",
    "SCOPE_LABELS_ZH",
    "SCOPE_ORDER",
    "SCOPE_TARGETED_SHARD",
    "SEVERITY_CRITICAL",
    "SEVERITY_INFO",
    "SEVERITY_WARN",
    # contracts
    "AlertRecord",
    "AuditEvidenceRecord",
    "CorrectionAction",
    "DepotDeviation",
    "DisturbanceEvent",
    "LeaderboardReport",
    "LeaderboardRow",
    "ReconcileConfig",
    "ReconcileError",
    "ReconciliationReport",
    "RedlineReport",
    "ScopeDecision",
    # service
    "RECON_DEPOT_POOL",
    "SCENARIO_VARIANTS",
    "ScenarioBundle",
    "ReconciliationService",
    "build_incident_scenario",
    "report_from_dict",
    "report_to_dict",
    "run_incident_reconciliation",
]
