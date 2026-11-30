"""`all` debe lanzar cada paso de Spark en un proceso separado."""
import sys

from cedh_pipeline import run


def test_all_runs_each_spark_step_in_its_own_process(monkeypatch):
    calls = []
    monkeypatch.setattr(sys, "argv", ["run", "all"])
    monkeypatch.setattr("cedh_pipeline.ingest.topdeck.ingest", lambda *a, **k: 0)
    monkeypatch.setattr("cedh_pipeline.ingest.scryfall.ingest", lambda *a, **k: None)
    monkeypatch.setattr(run.subprocess, "run", lambda cmd, check: calls.append(cmd[-1]))
    run.main()
    assert calls == ["silver", "gold", "model"]
