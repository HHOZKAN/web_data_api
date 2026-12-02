"""writers — écriture de sortie conforme au Contrat M1 → M2.

Deux formats, partitionnés et idempotents :
    write_parquet_partitioned  — défaut (colonnaire, compressé)
    write_jsonl_gz             — pour le semi-structuré imbriqué (GH Archive, GKG)

« Idempotent » = ré-écrire la MÊME unité la REMPLACE (pas d'append en double),
comme l'exige le §2 du contrat. Pour une source batch (un run = une période
entière, ex. un mois de taxis), l'unité est la partition entière. Pour une
source temps réel (un run = un lot de quelques minutes, ex. GDELT), l'unité est
le LOT, pas la partition (plusieurs lots partagent souvent la même partition
`year=/month=/day=`) : voir `file_tag` ci-dessous.
"""
from __future__ import annotations

import gzip
import json
import math
from pathlib import Path
from typing import Iterable

import pandas as pd


def _write_chunks(
    df: pd.DataFrame,
    out_dir: Path,
    *,
    compression: str,
    max_rows_per_file: int | None,
    file_tag: str | None,
) -> list[Path]:
    """Écrit `df` dans `out_dir` en 1+ fichiers `part-[tag-]NNNNN.parquet`.

    Un seul fichier si `max_rows_per_file` est None/≥ len(df) (cas habituel d'un
    lot M1 de démonstration) ; sinon découpe en tranches de `max_rows_per_file`
    lignes, comme l'annonce le contrat §2 (« part-00000... part-00001... »).

    Idempotence AU NIVEAU DU LOT : seuls les fichiers déjà écrits pour ce même
    `file_tag` sont supprimés avant réécriture ; les fichiers d'autres lots déjà
    présents dans `out_dir` (même partition, lot différent) sont laissés intacts.
    Sans `file_tag`, tous les `part-*.parquet` du dossier sont remplacés (= toute
    la partition), le comportement attendu pour une source batch.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    prefix = f"part-{file_tag}-" if file_tag else "part-"
    for old in out_dir.glob(f"{prefix}*.parquet"):
        old.unlink()

    n_parts = 1 if not max_rows_per_file else max(1, math.ceil(len(df) / max_rows_per_file))
    written: list[Path] = []
    for i in range(n_parts):
        chunk = df if n_parts == 1 else df.iloc[i * max_rows_per_file: (i + 1) * max_rows_per_file]
        path = out_dir / f"{prefix}{i:05d}.parquet"
        chunk.to_parquet(path, compression=compression, index=False)
        written.append(path)
    return written


def write_parquet_partitioned(
    df: pd.DataFrame,
    out_dir: str | Path,
    partition_cols: list[str],
    *,
    compression: str = "snappy",
    max_rows_per_file: int | None = None,
    file_tag: str | None = None,
) -> list[Path]:
    """Écrit `df` en Parquet partitionné sous `out_dir/col=val/…/part-*.parquet`.

    `max_rows_per_file` découpe chaque partition en plusieurs fichiers
    (`part-00000`, `part-00001`…) quand elle dépasse ce nombre de lignes.

    `file_tag` identifie le LOT de ce run (ex. l'horodatage du batch pour une
    source temps réel comme GDELT) : ré-exécuter avec le même tag remplace
    proprement CE lot (idempotence), un tag différent s'ajoute aux fichiers
    déjà présents dans la même partition sans les effacer. Sans `file_tag`
    (défaut), toute la partition est remplacée à chaque écriture — le bon
    comportement pour une source batch dont un run = une période entière.
    Renvoie la liste des fichiers écrits.
    """
    out_dir = Path(out_dir)
    if not partition_cols:
        return _write_chunks(
            df, out_dir, compression=compression, max_rows_per_file=max_rows_per_file, file_tag=file_tag
        )

    written: list[Path] = []
    for keys, group in df.groupby(partition_cols, sort=False):
        keys = keys if isinstance(keys, tuple) else (keys,)
        sub = out_dir
        for col, val in zip(partition_cols, keys):
            sub = sub / f"{col}={val}"
        group = group.drop(columns=partition_cols)
        written += _write_chunks(
            group, sub, compression=compression, max_rows_per_file=max_rows_per_file, file_tag=file_tag
        )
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
