"""manifest — génère le MANIFEST.json exigé par le Contrat M1 → M2 (§3).

Le MANIFEST est la « carte d'identité » du lot ingéré : il doit suffire à M2
pour dimensionner son traitement sans lire le code d'ingestion.
"""
from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any


def _git_commit(default: str = "unknown") -> str:
    try:
        # cwd = racine du dépôt : le commit est trouvé quel que soit le dossier
        # depuis lequel on lance le pipeline.
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=5,
            cwd=Path(__file__).resolve().parents[2],
        )
        return out.stdout.strip() or default
    except Exception:
        return default


def _dir_stats(data_dir: Path) -> tuple[int, int]:
    """(file_count, total_bytes) des fichiers de données sous data_dir."""
    files = [p for p in data_dir.rglob("*") if p.is_file()]
    return len(files), sum(p.stat().st_size for p in files)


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
