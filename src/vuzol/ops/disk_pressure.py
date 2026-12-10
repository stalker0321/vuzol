"""Backwards-compatible re-export of the heavy-claim disk free-space gate."""

from vuzol.storage.disk_pressure import (
    DISK_PRESSURE_CATEGORY,
    DISK_PRESSURE_SUMMARY,
    DiskPressureAssessment,
    FreeSpaceProbe,
    StatVfsProbe,
    assess_disk_pressure,
    assess_heavy_claim_gate,
    heavy_work_allowed,
    measurement_paths,
    report_claim_disk_pressure_deferred,
    reset_claim_defer_log_state_for_tests,
)

__all__ = [
    "DISK_PRESSURE_CATEGORY",
    "DISK_PRESSURE_SUMMARY",
    "DiskPressureAssessment",
    "FreeSpaceProbe",
    "StatVfsProbe",
    "assess_disk_pressure",
    "assess_heavy_claim_gate",
    "heavy_work_allowed",
    "measurement_paths",
    "report_claim_disk_pressure_deferred",
    "reset_claim_defer_log_state_for_tests",
]
