from __future__ import annotations

from datetime import datetime
from pathlib import Path
import sys

import pandas as pd
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.api.main import ALLOWED_HEADERS, ALLOWED_METHODS, ALLOWED_ORIGINS, app
from src.api.schemas import ExportResponse


client = TestClient(app)
VERCEL_ORIGIN = "https://util-ten-delta.vercel.app"


def test_health_endpoint_returns_json() -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert response.json() == {
        "status": "ok",
        "service": "util-api",
    }


def test_versioned_health_endpoint_returns_json() -> None:
    response = client.get("/api/v1/health")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert response.json() == {
        "status": "ok",
        "service": "util-api",
    }


def test_sample_optimization_reserves_the_whole_final_interval() -> None:
    response = client.post(
        "/api/v1/optimize",
        json={
            "zip_code": "93106",
            "compute_hours_required": 4,
            "deadline": "2026-03-12T21:00:00",
            "current_time_override": "2026-03-12T17:00:00",
            "objective": "carbon",
            "machine_watts": 1000,
            "forecast_mode": "demo",
        },
    )

    assert response.status_code == 200
    assert response.json()["schedule"]["recommended_window"] == {
        "start": "2026-03-12T17:00:00",
        "end": "2026-03-12T21:00:00",
        "selected_interval_count": 4,
    }


def test_extended_carbon_optimization_uses_best_intervals_beyond_live_forecast(monkeypatch) -> None:
    now = pd.Timestamp("2026-12-14T05:00:00Z")
    live_times = pd.date_range(now + pd.Timedelta(minutes=5), periods=288, freq="5min")
    history_times = pd.date_range(now - pd.Timedelta(days=7), now, freq="5min")
    live = pd.DataFrame({"timestamp": live_times, "carbon_g_per_kwh": 1196.7})
    live.loc[live_times.hour == 21, "carbon_g_per_kwh"] = 919.0
    history = pd.DataFrame({"timestamp": history_times, "carbon_g_per_kwh": 1196.7})
    history.loc[(history_times.hour >= 10) & (history_times.hour < 15), "carbon_g_per_kwh"] = 600.0

    monkeypatch.setattr("src.pipeline.resolve_zip_to_watttime_region", lambda zip_code: {
        "watttime_region": "LDWP", "latitude": 34.05, "longitude": -118.24, "location_lookup_status": "success",
    })
    monkeypatch.setattr("src.data_fetcher.get_watttime_forecast", lambda region: live.copy())
    monkeypatch.setattr("src.data_fetcher.get_watttime_historical", lambda region, days: history.copy())

    def sample_prices(*, target_timestamps, **kwargs):
        return pd.DataFrame({
            "timestamp": target_timestamps,
            "price_per_kwh": [0.03 if index < 48 else 0.15 for index in range(len(target_timestamps))],
            "price_signal_source": "live_forecast",
        })

    monkeypatch.setattr("src.data_fetcher.build_live_price_forecast_table", sample_prices)
    request = {
        "zip_code": "90012",
        "compute_hours_required": 4,
        "machine_watts": 1000,
        "deadline": (now + pd.Timedelta(hours=36)).isoformat(),
        "current_time_override": now.isoformat(),
        "objective": "carbon",
        "carbon_estimation_mode": "forecast_plus_historical_expectation",
    }
    response = client.post("/api/v1/optimize", json=request)

    assert response.status_code == 200, response.text
    run = response.json()
    rows = run["charts"]["carbon_timeseries"]["rows"]
    eligible_carbon = sorted(row["carbon_g_per_kwh"] for row in rows if row["eligible_flag"] == 1)
    selected = run["schedule"]["selected_intervals"]
    assert len(selected) == 48
    assert sorted(row["carbon_g_per_kwh"] for row in selected) == eligible_carbon[:48]
    assert min(row["timestamp"] for row in selected) > "2026-12-14T21:00:00"
    assert run["forecast"]["carbon_signal_mix"] == ["historical_pattern_estimate", "live_forecast"]
    assert not run["forecast"]["deadline_exceeds_coverage"]

    cost_response = client.post("/api/v1/optimize", json={**request, "objective": "cost"})
    assert cost_response.status_code == 200, cost_response.text
    cost_run = cost_response.json()
    assert cost_run["schedule"]["recommended_window"]["end"] < "2026-12-14T21:00:00"
    assert cost_run["metrics"]["optimized_carbon_kg"] > run["metrics"]["optimized_carbon_kg"]

    live_response = client.post("/api/v1/optimize", json={**request, "carbon_estimation_mode": "forecast_only"})
    assert live_response.status_code == 200, live_response.text
    assert live_response.json()["forecast"]["deadline_exceeds_coverage"]

    expired_response = client.post("/api/v1/optimize", json={
        **request,
        "current_time_override": (now + pd.Timedelta(hours=25)).isoformat(),
        "carbon_estimation_mode": "forecast_only",
    })
    assert expired_response.status_code == 503
    assert "expired" in expired_response.json()["detail"]


def test_warmup_endpoint_returns_json(monkeypatch) -> None:
    monkeypatch.setattr("src.location.zip_resolver.warm_zip_lookup", lambda country_code="US": None)

    response = client.post("/api/v1/warmup")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert response.json()["status"] == "ok"
    assert response.json()["service"] == "util-api"


def _fake_result() -> dict:
    timestamps = pd.to_datetime(
        [
            "2026-03-27T00:00:00",
            "2026-03-27T00:05:00",
            "2026-03-27T00:10:00",
        ]
    )
    forecast = pd.DataFrame(
        {
            "timestamp": timestamps,
            "carbon_g_per_kwh": [100.0, 95.0, 90.0],
            "price_per_kwh": [0.03, 0.03, 0.04],
            "carbon_source": ["live_forecast", "live_forecast", "live_forecast"],
            "price_signal_source": ["live_forecast", "live_forecast", "live_forecast"],
            "pricing_status": ["live_market", "live_market", "live_market"],
            "pricing_message": ["Using live CAISO pricing routed from the resolved WattTime region."] * 3,
            "pricing_source": ["CAISO"] * 3,
            "pricing_market": ["DAM"] * 3,
            "pricing_region_code": ["LDWP"] * 3,
            "pricing_node": ["TH_SP15_GEN-APND"] * 3,
            "forecast_region_used": ["LDWP"] * 3,
        }
    )
    optimized = forecast.copy()
    optimized["eligible_flag"] = [1, 1, 1]
    optimized["run_flag"] = [1, 1, 0]
    optimized["score"] = optimized["price_per_kwh"]

    schedule = pd.DataFrame(
        {
            "timestamp": timestamps,
            "eligible_flag": [1, 1, 1],
            "run_flag": [1, 1, 0],
            "recommended_action": ["Run", "Run", "Wait"],
            "price_per_kwh": [0.03, 0.03, 0.04],
            "carbon_g_per_kwh": [100.0, 95.0, 90.0],
        }
    )
    baseline = forecast.copy()
    baseline["baseline_run_flag"] = [1, 1, 0]

    workload = type(
        "Workload",
        (),
        {
            "zip_code": "90012",
            "compute_hours_required": 1,
            "deadline": datetime.fromisoformat("2026-03-27T06:00:00"),
            "objective": "cost",
            "machine_watts": 1000,
            "carbon_weight": 0.5,
            "price_weight": 0.5,
        },
    )()

    return {
        "workload_input": workload,
        "region": "LDWP",
        "location_info": {
            "zip_code": "90012",
            "latitude": 34.0614,
            "longitude": -118.2385,
            "watttime_region_full_name": "Los Angeles Dept of Water & Power",
            "signal_type_used": "co2_moer",
            "location_lookup_status": "success",
        },
        "forecast": forecast,
        "baseline": baseline,
        "optimized": optimized,
        "schedule": schedule,
        "metrics": {
            "baseline_cost": 0.12,
            "optimized_cost": 0.09,
            "cost_savings": 0.03,
            "cost_reduction_pct": 25.0,
            "baseline_carbon_kg": 1.2,
            "optimized_carbon_kg": 1.0,
            "carbon_savings_kg": 0.2,
            "carbon_reduction_pct": 16.7,
        },
    }


def test_optimize_endpoint_returns_frontend_safe_sections(monkeypatch) -> None:
    monkeypatch.setattr("src.api.service.execute_optimization", lambda request: _fake_result())

    response = client.post(
        "/api/v1/optimize",
        json={
            "zip_code": "90012",
            "compute_hours_required": 1,
            "deadline": "2026-03-27T06:00:00",
            "objective": "cost",
            "machine_watts": 1000,
            "include_diagnostics": True,
        },
    )

    assert response.status_code == 200
    payload = response.json()
    assert set(payload.keys()) == {
        "input",
        "location",
        "pricing",
        "forecast",
        "summary",
        "metrics",
        "schedule",
        "charts",
        "provenance",
        "diagnostics",
        "feasibility_analysis",
    }
    assert payload["location"]["resolved_region"] == "LDWP"
    assert payload["pricing"]["pricing_source"] == "CAISO"
    assert payload["pricing"]["pricing_market"] == "DAM"
    assert payload["pricing"]["badges"][0]["label"] == "Location Lookup"
    assert payload["metrics"]["optimized_cost"] == 0.09
    assert len(payload["schedule"]["selected_intervals"]) == 2
    assert payload["schedule"]["recommended_window"]["selected_interval_count"] == 2
    assert payload["schedule"]["recommended_window"]["end"] == "2026-03-27T00:10:00"
    assert payload["summary"]["recommended_end"] == "2026-03-27T00:10:00"
    assert payload["summary"]["cards"][0]["id"] == "optimized_cost"
    assert "price_timeseries" in payload["charts"]
    assert payload["charts"]["baseline_vs_optimized_comparison"]["rows"][0]["metric"] == "Cost"
    assert payload["diagnostics"]["price_alignment_method"] == "merge_asof_backward"
    assert payload["feasibility_analysis"]["summary"]["overall_label"] in {"Strong", "Moderate", "Marginal", "Infeasible"}
    assert "drivers" in payload["feasibility_analysis"]


def test_optimize_omits_feasibility_analysis_when_screening_fails(monkeypatch) -> None:
    monkeypatch.setattr("src.api.service.execute_optimization", lambda request: _fake_result())

    def _raise(*args, **kwargs):
        raise RuntimeError("screening failed")

    monkeypatch.setattr("src.analysis.feasibility_analysis.run_feasibility_from_pipeline_result", _raise)

    response = client.post(
        "/api/v1/optimize",
        json={
            "zip_code": "90012",
            "compute_hours_required": 1,
            "deadline": "2026-03-27T06:00:00",
            "objective": "cost",
            "machine_watts": 1000,
        },
    )

    assert response.status_code == 200
    payload = response.json()
    assert "feasibility_analysis" not in payload


def test_optimize_preflight_options_returns_cors_headers() -> None:
    response = client.options(
        "/api/v1/optimize",
        headers={
            "Origin": "http://127.0.0.1:5173",
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://127.0.0.1:5173"
    assert "POST" in response.headers["access-control-allow-methods"]
    assert "Content-Type" in response.headers["access-control-allow-headers"]


def test_optimize_post_returns_cors_headers_for_browser_origin(monkeypatch) -> None:
    monkeypatch.setattr("src.api.service.execute_optimization", lambda request: _fake_result())

    response = client.post(
        "/api/v1/optimize",
        headers={"Origin": "http://127.0.0.1:5173"},
        json={
            "zip_code": "90012",
            "compute_hours_required": 1,
            "deadline": "2026-03-27T06:00:00",
            "objective": "cost",
            "machine_watts": 1000,
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://127.0.0.1:5173"


def test_cors_configuration_explicitly_allows_browser_post_requirements() -> None:
    assert "POST" in ALLOWED_METHODS
    assert "OPTIONS" in ALLOWED_METHODS
    assert "Content-Type" in ALLOWED_HEADERS
    assert "http://127.0.0.1:5173" in ALLOWED_ORIGINS
    assert VERCEL_ORIGIN in ALLOWED_ORIGINS


def test_vercel_preflight_options_succeeds_for_coverage() -> None:
    response = client.options(
        "/api/v1/coverage",
        headers={
            "Origin": VERCEL_ORIGIN,
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "content-type",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == VERCEL_ORIGIN


def test_vercel_preflight_options_succeeds_for_optimize() -> None:
    response = client.options(
        "/api/v1/optimize",
        headers={
            "Origin": VERCEL_ORIGIN,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == VERCEL_ORIGIN
    assert "POST" in response.headers["access-control-allow-methods"]


def test_vercel_preflight_options_succeeds_for_export() -> None:
    response = client.options(
        "/api/v1/export",
        headers={
            "Origin": VERCEL_ORIGIN,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type",
        },
    )

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == VERCEL_ORIGIN
    assert "POST" in response.headers["access-control-allow-methods"]


def test_coverage_endpoint_returns_supported_markets() -> None:
    response = client.get("/api/v1/coverage")

    assert response.status_code == 200
    payload = response.json()
    assert payload["summary"].startswith("Util currently supports live location-aware pricing")
    assert len(payload["supported_live_markets"]) >= 2
    assert payload["unsupported_behavior"]["label"] == "Fallback pricing"


def test_export_endpoint_returns_artifact_info(monkeypatch) -> None:
    monkeypatch.setattr(
        "src.api.service.build_export_response",
        lambda request: ExportResponse(
            export_dir="c:/dev/util/exports/api/util-test",
            run_id="util-test",
            artifacts=[
                {
                    "filename": "util_run_summary.csv",
                    "display_name": "Run Summary",
                    "artifact_type": "csv",
                    "path": "c:/dev/util/exports/api/util-test/util_run_summary.csv",
                    "reference_path": "c:/dev/util/exports/api/util-test/util_run_summary.csv",
                    "size_bytes": 1234,
                }
            ],
            cloud_upload_enabled=False,
            cloud_message="",
            summary={"artifact_count": 1, "includes_provenance_summary": True, "export_type": "csv_package"},
        ),
    )

    response = client.post(
        "/api/v1/export",
        json={
            "zip_code": "90012",
            "compute_hours_required": 1,
            "deadline": "2026-03-27T06:00:00",
            "objective": "cost",
            "machine_watts": 1000,
        },
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["run_id"] == "util-test"
    assert payload["artifacts"][0]["filename"] == "util_run_summary.csv"
    assert payload["artifacts"][0]["artifact_type"] == "csv"
    assert payload["summary"]["includes_provenance_summary"] is True
