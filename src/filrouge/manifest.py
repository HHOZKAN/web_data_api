"""manifest — génère le MANIFEST.json exigé par le Contrat M1 → M2 (§3).

Le MANIFEST est la « carte d'identité » du lot ingéré : il doit suffire à M2
pour dimensionner son traitement sans lire le code d'ingestion.
"""
from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq


def _git_commit(default: str = "unknown") -> str:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=5,
        )
        return out.stdout.strip() or default
    except Exception:
        return default


def _dir_stats(data_dir: Path) -> tuple[int, int]:
    """(file_count, total_bytes) des fichiers de données sous data_dir."""
    files = [p for p in data_dir.rglob("*") if p.is_file()]
    return len(files), sum(p.stat().st_size for p in files)


def count_rows(data_dir: str | Path) -> int:
    """Nombre TOTAL de lignes sous `data_dir`, tous fichiers Parquet confondus.

    Lit uniquement les métadonnées (`num_rows`), pas les données : rapide même
    sur de nombreux fichiers. Pour une source temps réel où plusieurs lots
    s'accumulent dans la même partition (voir `writers.file_tag`), c'est ce
    total cumulé — pas la taille du dernier lot — que `record_count` doit
    refléter dans le MANIFEST (§3 du contrat : décrire le dataset disponible).
    """
    data_dir = Path(data_dir)
    if not data_dir.exists():
        return 0
    return sum(pq.ParquetFile(p).metadata.num_rows for p in data_dir.rglob("*.parquet"))


def date_range_from_partitions(
    data_dir: str | Path, partition_cols: tuple[str, str, str] = ("year", "month", "day")
) -> tuple[str, str]:
    """Étendue (min, max) de dates couverte par les dossiers `col=val/` sous `data_dir`.

    Générique : lit les noms de dossiers de partition (`year=2026/month=12/day=1`),
    pas les données. Reflète donc, comme `count_rows`, l'état CUMULÉ du dataset
    (toutes les exécutions passées), pas seulement le dernier run — cohérent avec
    `record_count`/`file_count`/`total_bytes` du même MANIFEST. Renvoie
    `("n/a", "n/a")` si aucune partition n'est trouvée.
    """
    data_dir = Path(data_dir)
    y_col, m_col, d_col = partition_cols
    pattern = re.compile(
        rf"{y_col}=(\d+)[/\\]{m_col}=(\d+)[/\\]{d_col}=(\d+)"
    )
    dates = set()
    if data_dir.exists():
        for p in data_dir.rglob(f"{d_col}=*"):
            m = pattern.search(str(p))
            if m:
                y, mo, d = (int(g) for g in m.groups())
                dates.add(f"{y:04d}-{mo:02d}-{d:02d}")
    if not dates:
        return "n/a", "n/a"
    return min(dates), max(dates)


def build_manifest(
    *,
    source: str,
    subject_code: str,
    extracted_at_utc: str,
    date_from: str,
    date_to: str,
    partition_scheme: str,
    record_count: int,
    data_dir: str | Path,
    schema_version: str = "1.0",
    known_issues_count: int = 0,
    notes: str = "",
) -> dict[str, Any]:
    """Assemble le dict du MANIFEST. `extracted_at_utc` est passé par l'appelant
    (pas de Date.now caché : horodatage explicite et reproductible en test)."""
    data_dir = Path(data_dir)
    file_count, total_bytes = _dir_stats(data_dir) if data_dir.exists() else (0, 0)
    return {
        "source": source,
        "subject_code": subject_code,
        "extracted_at_utc": extracted_at_utc,
        "date_range": {"from": date_from, "to": date_to},
        "partition_scheme": partition_scheme,
        "record_count": record_count,
        "file_count": file_count,
        "total_bytes": total_bytes,
        "schema_version": schema_version,
        "ingestion_commit": _git_commit(),
        "known_issues_count": known_issues_count,
        "notes": notes,
    }


def write_manifest(manifest: dict[str, Any], repo_root: str | Path) -> Path:
    path = Path(repo_root) / "MANIFEST.json"
    path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return path
