"""The stored weekly checks and the geopolitical risk reading, validated for the dashboard: the alert expected-move model
(services/agents/alert_move_job.py), the second-model audit of the text extractors (services/agents/extract_audit_job.py) and the
Caldara-Iacoviello index (shared/utils/gpr.py). A part never stored is None; a part stored but unreadable is named in `unreadable`. Pure.
"""
from __future__ import annotations

import logging
from typing import Any, List, Optional, Type, TypeVar, Union

from pydantic import BaseModel, ValidationError

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("utils.model_checks")

Blob = Union[str, bytes, None]

EXTRACTORS = (("headline_read", "Headline reading"), ("activist_13d", "Activist filing intent"), ("guidance", "Company guidance"))


class AlertMove(BaseModel):
    generated_at: Optional[str] = None
    alerts: int
    weeks: int
    validated: bool
    mean_ic: Optional[float] = None
    baseline_ic: Optional[float] = None
    t: Optional[float] = None
    reason: Optional[str] = None


class Agreement(BaseModel):
    key: str
    label: str
    n: int
    agree: Optional[float] = None
    kappa: Optional[float] = None


class Extraction(BaseModel):
    generated_at: str
    auditor: str
    checks: List[Agreement]


class GeoRisk(BaseModel):
    as_of: str
    ma7: float
    year_mean: float
    z: Optional[float] = None
    elevated: bool


class ModelChecks(BaseModel):
    alert_move: Optional[AlertMove] = None
    extraction: Optional[Extraction] = None
    geopolitical: Optional[GeoRisk] = None
    unreadable: List[str] = []


class _Stats(BaseModel):
    n: int
    agree: Optional[float] = None
    kappa: Optional[float] = None


class _Audit(BaseModel):
    generated_at: str
    auditor: str
    headline_read: Optional[_Stats] = None
    activist_13d: Optional[_Stats] = None
    guidance: Optional[_Stats] = None


M = TypeVar("M", bound=BaseModel)


def _read(model: Type[M], blob: Blob, name: str, unreadable: List[str]) -> Optional[M]:
    if not blob:
        return None
    try:
        return model.model_validate_json(blob)
    except ValidationError as e:
        swallowed(f"utils.model_checks.{name}", e, logger)
        unreadable.append(name)
        return None


def build(alert_move: Blob, audit: Blob, gpr: Blob) -> ModelChecks:
    unreadable: List[str] = []
    move = _read(AlertMove, alert_move, "alert_move", unreadable)
    read = _read(_Audit, audit, "extraction", unreadable)
    risk = _read(GeoRisk, gpr, "geopolitical", unreadable)
    extraction: Optional[Extraction] = None
    if read is not None:
        checks = []
        for key, label in EXTRACTORS:
            stats: Any = getattr(read, key)
            if stats is not None:
                checks.append(Agreement(key=key, label=label, n=stats.n, agree=stats.agree, kappa=stats.kappa))
        extraction = Extraction(generated_at=read.generated_at, auditor=read.auditor, checks=checks)
    return ModelChecks(alert_move=move, extraction=extraction, geopolitical=risk, unreadable=unreadable)


__all__ = ["Agreement", "AlertMove", "Extraction", "GeoRisk", "ModelChecks", "build"]
