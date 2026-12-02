"""writers — écriture de sortie conforme au Contrat M1 → M2.

Deux formats, partitionnés et idempotents :
    write_parquet_partitioned  — défaut (colonnaire, compressé)
    write_jsonl_gz             — pour le semi-structuré imbriqué (GH Archive, GKG)

« Idempotent » = ré-écrire une partition la REMPLACE (pas d'append en double),
comme l'exige le §2 du contrat.
"""
from __future__ import annotations

import gzip
import json
import shutil
from pathlib import Path
from typing import Iterable

import pandas as pd


def write_parquet_partitioned(
    df: pd.DataFrame,
    out_dir: str | Path,
    partition_cols: list[str],
    *,
    compression: str = "snappy",
    max_rows_per_file: int | None = None,
) -> list[Path]:
    """Écrit `df` en Parquet partitionné sous `out_dir/col=val/…/part-*.parquet`.

    Remplace proprement les partitions concernées (idempotence). Si
    `max_rows_per_file` est donné, chaque partition est découpée en fichiers
    numérotés part-00000, part-00001… de `max_rows_per_file` lignes au plus
    (contrat §2 : numérotation au sein de chaque partition). Renvoie la liste
    des fichiers écrits.
    """
    out_dir = Path(out_dir)
    written: list[Path] = []
    if not partition_cols:
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / "part-00000.parquet"
        df.to_parquet(path, compression=compression, index=False)
        return [path]

    for keys, group in df.groupby(partition_cols, sort=False):
        keys = keys if isinstance(keys, tuple) else (keys,)
        sub = out_dir
        for col, val in zip(partition_cols, keys):
            sub = sub / f"{col}={val}"
        if sub.exists():
            shutil.rmtree(sub)  # remplace la partition -> idempotent
        sub.mkdir(parents=True, exist_ok=True)
        group = group.drop(columns=partition_cols)
        chunk = max_rows_per_file or len(group)
        for i, start in enumerate(range(0, len(group), chunk)):
            path = sub / f"part-{i:05d}.parquet"
            group.iloc[start:start + chunk].to_parquet(
                path, compression=compression, index=False
            )
            written.append(path)
    return written


def write_jsonl_gz(records: Iterable[dict], path: str | Path) -> int:
    """Écrit un itérable de dicts en JSONL gzippé. Renvoie le nombre de lignes."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            n += 1
    return n


def write_sample(df: pd.DataFrame, repo_root: str | Path, source: str, n: int = 1000) -> Path:
    """Versionne un échantillon (<= n lignes) sous data/sample/<source>.parquet.

    C'est ce que l'aval consulte pour vérifier la forme sans télécharger le lot.
    """
    repo_root = Path(repo_root)
    out = repo_root / "data" / "sample" / f"{source}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    df.head(n).to_parquet(out, index=False)
    return out
