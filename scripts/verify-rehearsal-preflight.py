#!/usr/bin/env python3
"""Fail-closed rehearsal preflight status gate for DEMO-02.

Uses explicit conditional checks and SystemExit (never `assert`) so that
`PYTHONOPTIMIZE=1` / `python3 -O` cannot bypass pilot vs official mode checks.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

PILOT_STATUS = "PREPARED_PENDING_OFFICIAL_GATES"
OFFICIAL_STATUS = "PASS_OFFICIAL_READY"


def _fail(message: str) -> None:
    print(message, file=sys.stderr)
    raise SystemExit("Preflight status mismatch")


def _load_preflight_json(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        print(f"Preflight JSON missing or unsafe path: {path}", file=sys.stderr)
        raise SystemExit("Preflight report missing")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        print(f"Invalid preflight JSON at {path}: {exc}", file=sys.stderr)
        raise SystemExit("Preflight report invalid") from exc
    if not isinstance(payload, dict):
        print(f"Preflight JSON root must be an object: {path}", file=sys.stderr)
        raise SystemExit("Preflight report invalid")
    return payload


def verify_preflight_report(
    payload: dict[str, Any],
    mode: str,
    require_local_receipt: bool = False,
) -> None:
    """Validate preflight report flags for `pilot` or `official` rehearsal mode."""
    if mode not in {"pilot", "official"}:
        _fail(f"Unsupported rehearsal mode: {mode!r}")

    overall_status = payload.get("overall_status")
    official_ready = payload.get("official_release_ready")
    pending_gates = payload.get("pending_official_gates")

    common_valid = (
        payload.get("task_id") == "DEMO-01"
        and payload.get("demo_package_prepared") is True
        and payload.get("depends_on_power_bi") is False
        and payload.get("stage_40_year_rerun_required") is False
        and isinstance(pending_gates, list)
    )
    if not common_valid:
        _fail(
            "Common preflight invariants failed: "
            f"task_id={payload.get('task_id')!r}, "
            f"demo_package_prepared={payload.get('demo_package_prepared')!r}, "
            f"depends_on_power_bi={payload.get('depends_on_power_bi')!r}, "
            f"stage_40_year_rerun_required={payload.get('stage_40_year_rerun_required')!r}, "
            f"pending_official_gates={pending_gates!r}"
        )

    if mode == "pilot":
        expected_desc = (
            f"overall_status={PILOT_STATUS!r}, "
            "official_release_ready=False, non-empty pending_official_gates"
        )
        valid = (
            overall_status == PILOT_STATUS
            and official_ready is False
            and len(pending_gates) > 0
        )
    else:
        expected_desc = (
            f"overall_status={OFFICIAL_STATUS!r}, "
            "official_release_ready=True, pending_official_gates=[]"
        )
        valid = (
            overall_status == OFFICIAL_STATUS
            and official_ready is True
            and pending_gates == []
        )

    if not valid:
        actual_desc = (
            f"overall_status={overall_status!r}, "
            f"official_release_ready={official_ready!r}, "
            f"pending_official_gates={pending_gates!r}"
        )
        _fail(f"Mode={mode} expected ({expected_desc}) but got ({actual_desc})")

    if require_local_receipt:
        receipt = payload.get("local_research_receipt")
        receipt_valid = (
            isinstance(receipt, dict)
            and receipt.get("checked") is True
            and receipt.get("status") == "TEAM_RESEARCH_VERIFIED"
            and receipt.get("all_shards_verified") is True
        )
        if not receipt_valid:
            _fail(f"Mode={mode} expected verified local_research_receipt, got {receipt!r}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=("pilot", "official"),
        required=True,
        help="Target DEMO-02 rehearsal track (`pilot` for v1 offline, `official` for v2).",
    )
    parser.add_argument(
        "--preflight-json",
        type=Path,
        required=True,
        help="Path to the freshly written preflight JSON inside the current session directory.",
    )
    parser.add_argument(
        "--require-local-receipt",
        action="store_true",
        help="Require `local_research_receipt` in the preflight JSON to be TEAM_RESEARCH_VERIFIED.",
    )
    args = parser.parse_args(argv)

    payload = _load_preflight_json(args.preflight_json)
    verify_preflight_report(
        payload=payload,
        mode=args.mode,
        require_local_receipt=args.require_local_receipt,
    )
    print(
        f"task=DEMO-02 mode={args.mode} preflight_gate=PASSED "
        f"overall_status={payload['overall_status']} "
        f"official_release_ready={payload['official_release_ready']} "
        f"pending_gates={len(payload['pending_official_gates'])}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
