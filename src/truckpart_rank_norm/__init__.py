"""Multi-depot heavy-duty truck spare part ranking normalization engine."""

from .coordinator import RankNormCoordinator
from .reconciliation import (
    ReconcileConfig,
    ReconciliationReport,
    ReconciliationService,
    ScopeDecision,
    build_incident_scenario,
    run_incident_reconciliation,
)

__all__ = [
    "RankNormCoordinator",
    "ReconciliationService",
    "ReconcileConfig",
    "ReconciliationReport",
    "ScopeDecision",
    "build_incident_scenario",
    "run_incident_reconciliation",
]
__version__ = "0.1.0"
