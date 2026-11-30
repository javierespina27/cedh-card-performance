"""Almacenamiento del lago en local y en S3 (servidor S3 simulado con moto)."""
import json
from datetime import date

import pytest

from cedh_pipeline.config import Settings
from cedh_pipeline.ingest import scryfall, topdeck
from cedh_pipeline.storage import LakePath, Storage


def test_lakepath_keeps_scheme():
    p = LakePath("s3a://cedh-lake") / "bronze" / "topdeck"
    assert p == "s3a://cedh-lake/bronze/topdeck"
    assert p.name == "topdeck" and p.parent == "s3a://cedh-lake/bronze"
    assert LakePath("data") / "/silver/" == "data/silver"


def test_settings_paths_local_and_s3(tmp_path):
    local = Settings(data_dir=tmp_path, lake_root=None)
    assert local.silver == f"{tmp_path}/silver"
    remote = Settings(data_dir=tmp_path, lake_root="s3a://cedh-lake")
    assert remote.gold == "s3a://cedh-lake/gold"
    assert remote.exports == tmp_path / "exports"          # los CSV siguen siendo locales


def test_local_storage(tmp_path):
    st = Storage(str(tmp_path / "lake"))
    st.ensure_root()
    path = LakePath(str(tmp_path / "lake")) / "a" / "b.json"
    with st.open_write(path, "w", encoding="utf-8") as fh:
        fh.write("hola")
    assert st.exists(path) and st.size(path) == 4
    assert st.glob(LakePath(str(tmp_path / "lake")) / "a" / "*.json") == [str(path)]
    assert not list((tmp_path / "lake" / "a").glob("*.tmp"))  # sin temporales


def test_local_write_is_atomic(tmp_path):
    st = Storage(str(tmp_path))
    path = LakePath(str(tmp_path)) / "x.txt"
    with pytest.raises(RuntimeError):
        with st.open_write(path, "w") as fh:
            fh.write("a medias")
            raise RuntimeError("fallo a mitad de escritura")
    assert not st.exists(path)                           # nunca queda un fichero a medias
    assert not list(tmp_path.glob("*.tmp"))


# --------------------------------------------------------------------------- S3
@pytest.fixture(scope="module")
def s3_server():
    moto_server = pytest.importorskip("moto.server")
    server = moto_server.ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


@pytest.fixture
def s3_env(s3_server, monkeypatch):
    monkeypatch.setenv("S3_ENDPOINT", s3_server)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    return s3_server


def test_s3_storage(s3_env):
    st = Storage("s3a://lake-test")
    st.ensure_root()
    path = LakePath("s3a://lake-test") / "bronze" / "x" / "f.jsonl"
    with st.open_write(path, "w", encoding="utf-8") as fh:
        fh.write('{"a": 1}\n')
    assert st.exists(path)
    assert st.glob(LakePath("s3a://lake-test") / "bronze" / "*" / "*.jsonl") == [path]


def test_topdeck_ingest_writes_to_s3(s3_env, monkeypatch, tmp_path):
    cfg = Settings(data_dir=tmp_path, lake_root="s3a://lake-topdeck", topdeck_api_key="x",
                   topdeck_seconds_between_requests=0,
                   ingest_start=date(2026, 1, 1), ingest_end=date(2026, 1, 10), ingest_window_days=7)
    calls = []

    def fake_search(self, start, end):
        calls.append(start)
        return [{"TID": f"t-{start}", "tournamentName": "cEDH test", "standings": []}]

    monkeypatch.setattr(topdeck.TopDeckClient, "search_tournaments", fake_search)
    assert topdeck.ingest(cfg) == 2

    st = Storage(cfg.root)
    files = st.glob(cfg.bronze / "topdeck" / "tournaments" / "*" / "*.json")
    assert len(files) == 2 and all(f.startswith("s3a://lake-topdeck/bronze/") for f in files)
    with st.fs.open(st._strip(files[0]), "r") as fh:
        assert json.loads(fh.readline())["TID"].startswith("t-2026-01-01")


def test_scryfall_latest_bulk_on_s3(s3_env, tmp_path):
    cfg = Settings(data_dir=tmp_path, lake_root="s3a://lake-scry")
    st = Storage(cfg.root)
    st.ensure_root()
    base = cfg.bronze / "scryfall" / cfg.scryfall_bulk_type
    for d in ("2026-11-27", "2026-11-28"):
        with st.open_write(base / f"ingest_date={d}" / "cards.jsonl.gz", "wb") as fh:
            fh.write(b"x")
    assert scryfall.latest_bulk_path(cfg) == base / "ingest_date=2026-11-28" / "cards.jsonl.gz"


def test_ensure_root_waits_for_s3(s3_env, monkeypatch):
    """Si MinIO aún no acepta conexiones, ensure_root reintenta en vez de fallar."""
    st = Storage("s3a://lake-retry")
    real_exists, calls = st.fs.exists, []

    def flaky_exists(path):
        calls.append(path)
        if len(calls) < 3:
            raise ConnectionError("connection refused")
        return real_exists(path)

    monkeypatch.setattr(st.fs, "exists", flaky_exists)
    st.ensure_root(retries=5, wait=0)
    assert len(calls) == 3
    monkeypatch.setattr(st.fs, "exists", real_exists)
    assert st.exists("s3a://lake-retry")


def test_ensure_root_gives_up(s3_env, monkeypatch):
    st = Storage("s3a://lake-down")
    monkeypatch.setattr(st.fs, "exists", lambda p: (_ for _ in ()).throw(ConnectionError("down")))
    with pytest.raises(RuntimeError, match="No se puede conectar"):
        st.ensure_root(retries=2, wait=0)
