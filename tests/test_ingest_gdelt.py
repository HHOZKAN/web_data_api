"""Tests du pipeline d'ingestion GDELT (sans accès réseau).

Lancement, depuis la racine du dépôt :
    python -m pytest
"""
from __future__ import annotations

import importlib.util
import io
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))
from filrouge import manifest, net, writers  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "ingest_gdelt", REPO_ROOT / "ingestion" / "ingest_gdelt.py")
ig = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ig)


# ── Utilitaires ────────────────────────────────────────────────────────────────

def make_row(event_id: int, event_code: str = "010",
             dateadded: str = "20261016000000") -> list[str]:
    """Une ligne brute GDELT (61 champs) avec quelques valeurs réalistes."""
    row = [""] * len(ig.GDELT_COLUMNS)
    values = {
        "GLOBALEVENTID": str(event_id), "SQLDATE": "20261016",
        "Actor1CountryCode": "USA", "EventCode": event_code, "QuadClass": "1",
        "GoldsteinScale": "0.0", "NumMentions": "4", "AvgTone": "-1.5",
        "ActionGeo_CountryCode": "US", "ActionGeo_Lat": "38.9",
        "ActionGeo_Long": "-77.0", "DATEADDED": dateadded,
        "SOURCEURL": "https://example.org/a",
    }
    for name, value in values.items():
        row[ig.GDELT_COLUMNS.index(name)] = value
    return row


def make_zip(rows: list[list[str]]) -> bytes:
    """Un zip export GDELT : un CSV TAB-séparé, sans en-tête."""
    text = "\n".join("\t".join(r) for r in rows) + "\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("20261016000000.export.CSV", text)
    return buf.getvalue()


class FakeResponse:
    def __init__(self, content: bytes):
        self.content = content


NO_WAIT = net.RateLimiter(min_interval=0)


# ── Lecture et typage ──────────────────────────────────────────────────────────

def test_codebook_has_61_columns():
    assert len(ig.GDELT_COLUMNS) == 61
    assert set(ig.KEEP) <= set(ig.GDELT_COLUMNS)


def test_build_output_types_and_leading_zeros():
    raw = pd.DataFrame([make_row(1, "010"), make_row(2, "0231")],
                       columns=ig.GDELT_COLUMNS, dtype="string")
    df = ig.build_output(raw)
    assert df["EventCode"].tolist() == ["010", "0231"]  # zéros de tête conservés
    assert str(df["GLOBALEVENTID"].dtype) == "Int64"
    assert str(df["AvgTone"].dtype) == "float64"
    assert str(df["dateadded_utc"].dt.tz) == "UTC"
    assert df[["year", "month", "day"]].iloc[0].tolist() == [2026, 10, 16]


def test_fetch_export_reads_and_caches(tmp_path, monkeypatch):
    calls = []

    def fake_get(url, **kwargs):
        calls.append(url)
        return FakeResponse(make_zip([make_row(1), make_row(2)]))

    monkeypatch.setattr(ig.net, "get", fake_get)
    url = ig.EXPORT_URL.format("20261016000000")
    df = ig.fetch_export(url, NO_WAIT, limit=100, cache_dir=tmp_path)
    assert len(df) == 2
    assert (tmp_path / "20261016000000.export.CSV.zip").exists()

    # Deuxième lecture : servie par le cache, sans nouvel appel réseau.
    df2 = ig.fetch_export(url, NO_WAIT, limit=100, cache_dir=tmp_path)
    assert len(df2) == 2 and len(calls) == 1


def test_corrupted_cache_is_removed(tmp_path, monkeypatch):
    cached = tmp_path / "20261016000000.export.CSV.zip"
    cached.write_bytes(b"pas un zip")
    monkeypatch.setattr(ig.net, "get", lambda *a, **k: pytest.fail("pas d'appel réseau"))
    with pytest.raises(zipfile.BadZipFile):
        ig.fetch_export(ig.EXPORT_URL.format("20261016000000"), NO_WAIT, 100, tmp_path)
    assert not cached.exists()  # sera retéléchargé à la prochaine relance


# ── Robustesse du run ──────────────────────────────────────────────────────────

def test_one_bad_lot_does_not_stop_the_run(monkeypatch):
    """Un lot illisible est compté comme manquant ; les autres sont gardés."""
    bad = "20261016001500"

    def fake_fetch(url, limiter, limit, cache_dir=None):
        if bad in url:
            raise ValueError("CSV illisible")
        return pd.DataFrame([make_row(1)], columns=ig.GDELT_COLUMNS)

    monkeypatch.setattr(ig, "fetch_export", fake_fetch)
    start = datetime(2026, 10, 16, tzinfo=timezone.utc)
    raw, ok, missing, truncated = ig.fetch_days(start, 1, NO_WAIT, limit=100)
    assert missing == [bad]
    assert len(ok) == 95 and len(raw) == 95
    assert truncated == []


def test_truncated_lot_is_reported(monkeypatch):
    def fake_fetch(url, limiter, limit, cache_dir=None):
        return pd.DataFrame([make_row(i) for i in range(limit)], columns=ig.GDELT_COLUMNS)

    monkeypatch.setattr(ig, "fetch_export", fake_fetch)
    start = datetime(2026, 10, 16, tzinfo=timezone.utc)
    _, ok, _, truncated = ig.fetch_days(start, 1, NO_WAIT, limit=3)
    assert truncated == ok  # chaque lot atteint la limite


def test_no_lot_at_all_raises(monkeypatch):
    def fake_fetch(*args, **kwargs):
        raise RuntimeError("réseau coupé")

    monkeypatch.setattr(ig, "fetch_export", fake_fetch)
    start = datetime(2026, 10, 16, tzinfo=timezone.utc)
    with pytest.raises(RuntimeError, match="Aucun lot"):
        ig.fetch_days(start, 1, NO_WAIT, limit=100)


# ── Écriture et MANIFEST ───────────────────────────────────────────────────────

def test_partition_rewrite_is_idempotent(tmp_path):
    df = ig.build_synthetic(n=50)
    for _ in range(2):
        writers.write_parquet_partitioned(df, tmp_path, ["year", "month", "day"],
                                          max_rows_per_file=20)
    assert len(pd.read_parquet(tmp_path)) == 50  # pas de doublons
    assert len(list(tmp_path.rglob("*.parquet"))) == 3  # 20 + 20 + 10 lignes


def test_manifest_counts_only_files_of_the_run(tmp_path):
    df = ig.build_synthetic(n=10)
    stale = tmp_path / "year=2020" / "month=1" / "day=1" / "part-00000.parquet"
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"x" * 1000)  # partition laissée par un ancien run

    written = writers.write_parquet_partitioned(df, tmp_path, ["year", "month", "day"])
    man = manifest.build_manifest(
        source="gdelt", subject_code="E", extracted_at_utc="2026-01-01T00:00:00Z",
        date_from="2026-09-15", date_to="2026-09-15", partition_scheme="year/month/day",
        record_count=len(df), data_dir=tmp_path, files=written)
    assert man["file_count"] == len(written) == 1
    assert man["total_bytes"] == sum(p.stat().st_size for p in written)


def test_known_issues_count_matches_doc(tmp_path):
    doc = tmp_path / "known_issues.md"
    doc.write_text("# Titre\n## Section\n### 1. A\ntexte\n### 2. B\n", encoding="utf-8")
    assert ig.count_known_issues(doc) == 2
    assert ig.count_known_issues(tmp_path / "absent.md") == 0
    assert ig.count_known_issues() > 0  # le vrai document du dépôt
