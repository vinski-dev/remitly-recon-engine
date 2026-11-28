from __future__ import annotations

import logging
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

from ai_triage_agent.triage_agent import (
    emit_quality_readiness_verdict,
    emit_raw_profile_audit,
    emit_triage_digest,
    main,
)


def _mock_engine_with_rows(summary_rows: list[tuple], top_rows: list[tuple]) -> MagicMock:
    conn = MagicMock()
    first_result = MagicMock()
    first_result.fetchall.return_value = summary_rows
    second_result = MagicMock()
    second_result.fetchall.return_value = top_rows
    conn.execute.side_effect = [first_result, second_result]

    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = conn
    return engine


def test_emit_triage_digest_logs_warning_when_tier1_breaks_exist(caplog: pytest.LogCaptureFixture) -> None:
    engine = _mock_engine_with_rows(
        summary_rows=[
            (
                "TIER_1_CRITICAL_BREAK",
                "1_PARTNER_UNDERPOSTING_OR_FX_BREAK",
                19,
                Decimal("283.80"),
            ),
            (
                "TIER_2_TIMING_EXPLAINED",
                "2_TIMING_CUTOFF_SHIFT",
                49,
                Decimal("0.00"),
            ),
        ],
        top_rows=[
            (
                "TXN_20261116_0001",
                "US_TO_PH",
                "PARTNER_BDO_PH",
                Decimal("24.50"),
                "1_PARTNER_UNDERPOSTING_OR_FX_BREAK",
            )
        ],
    )

    with caplog.at_level(logging.WARNING):
        digest = emit_triage_digest(run_date="2026-11-26", engine=engine, top_n=5)

    assert digest["run_date"] == "2026-11-26"
    assert digest["tier1_critical_count"] == 19
    assert digest["tier1_variance_usd"] == 283.80
    assert len(digest["top_critical_breaks"]) == 1
    assert "19 Tier-1 critical break(s) totaling $283.80 USD variance" in caplog.text


def test_emit_triage_digest_logs_info_when_zero_tier1_breaks(caplog: pytest.LogCaptureFixture) -> None:
    engine = _mock_engine_with_rows(
        summary_rows=[
            (
                "TIER_2_TIMING_EXPLAINED",
                "2_TIMING_CUTOFF_SHIFT",
                12,
                Decimal("0.00"),
            ),
        ],
        top_rows=[],
    )

    with caplog.at_level(logging.INFO):
        digest = emit_triage_digest(run_date="2026-11-26", engine=engine)

    assert digest["tier1_critical_count"] == 0
    assert digest["tier1_variance_usd"] == 0.0
    assert "0 Tier-1 critical breaks detected" in caplog.text


def test_cli_main_invokes_emit_triage_digest() -> None:
    with patch("ai_triage_agent.triage_agent.emit_triage_digest") as mock_emit:
        exit_code = main(["--run-date", "2026-11-26", "--top-n", "5"])
    assert exit_code == 0
    mock_emit.assert_called_once_with(run_date="2026-11-26", top_n=5)


def test_emit_raw_profile_audit_computes_duplicate_retries() -> None:
    conn = MagicMock()
    result = MagicMock()
    result.fetchone.return_value = (4485, 4400, 12800, 27)
    conn.execute.return_value = result
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = conn

    summary = emit_raw_profile_audit(run_date="2026-11-26", engine=engine)
    assert summary["raw_payment_events_count"] == 4485
    assert summary["duplicate_webhook_retries"] == 85
    assert summary["dlq_quarantine_count"] == 27


def test_emit_quality_readiness_verdict_flags_use_with_care_on_tier1_breaks() -> None:
    conn = MagicMock()
    result = MagicMock()
    result.fetchone.return_value = (19, 1, 27)
    conn.execute.return_value = result
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = conn

    summary = emit_quality_readiness_verdict(run_date="2026-11-26", engine=engine)
    assert summary["verdict"] == "USE_WITH_CARE"
    assert summary["tier1_breaks"] == 19
    assert summary["corridor_spike_alerts"] == 1
