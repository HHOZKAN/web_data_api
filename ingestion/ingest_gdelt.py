#!/usr/bin/env python3
"""Référence M1 — Sujet E · GDELT 2.0 Event Database (flux temps réel, sans clé).

Démontre un sourcing conforme au Contrat M1 → M2 sur la source la plus ambitieuse
du fil rouge :
  - consomme le VRAI flux temps réel GDELT 2.0 (fichiers CSV bruts rafraîchis
    toutes les 15 minutes, sans clé, licence libre avec attribution) ;
  - assimile le codebook CAMEO : ~61 colonnes TAB-séparées SANS EN-TÊTE, qu'on
    nomme explicitement (le grand piège de cette source) ;
  - respecte le débit public de 1 requête / 5 s via net.RateLimiter(min_interval=5) ;
  - construit un DataFrame typé, horodatage en UTC, partitionné year/month/day ;
  - écrit Parquet partitionné + échantillon + MANIFEST.

⚠ Piège pédagogique central (à transmettre en M3) : GDELT mesure la COUVERTURE
MÉDIATIQUE d'événements, PAS la vérité terrain. NumMentions / AvgTone sont un
« signal de couverture » (combien de fois et sur quel ton la presse mondiale en
parle), fortement biaisé vers les pays sur-couverts et l'actualité anglophone.
Toute cible ML (volume de conflits, escalade, ton par pays) doit être cadrée
comme « intensité de couverture », jamais comme fait avéré. On le documente dès
l'ingestion (voir known_issues.md).

⚠ Deuxième piège (dates) : SQLDATE = date de l'ÉVÉNEMENT (peut remonter à des
années), DATEADDED = date d'AJOUT au flux (l'instant d'ingestion). Un lot 15 min
partagé sur DATEADDED tient dans UNE partition propre ; partitionné sur SQLDATE il
se fragmenterait sur des mois. On partitionne donc sur DATEADDED (voir plus bas).

Amorçage d'un passé récent (`--since`/`--until`) : le serveur HTTP de GDELT sert
directement n'importe quel lot de 15 min depuis le lancement de GDELT 2.0
(19/02/2015), pas seulement le dernier — aucune clé, aucun compte requis. Pour
un historique massif (100 M+ événements, base GKG de plusieurs To), voir plutôt
le dataset public BigQuery `gdelt-bq.gdeltv2` (discipline coût stricte, jamais
SELECT *, toujours borné par date) — hors scope ici, ça demande des credentials
GCP et casse le « sans clé » de ce pipeline.

Lancement (depuis la racine du dépôt) :
    python ingestion/ingest_gdelt.py --limit 5000
    python ingestion/ingest_gdelt.py --offline            # échantillon synthétique (hors ligne)
    python ingestion/ingest_gdelt.py --since 2026-11-28    # backfill HTTP, UTC, jusqu'à maintenant
    python ingestion/ingest_gdelt.py --since 2026-11-28 --until 2026-11-29
"""
from __future__ import annotations

import argparse
import csv
import io
import re
import sys
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from filrouge import manifest, net, writers  # noqa: E402

# Racine du serveur HTTP GDELT : sert aussi bien le dernier lot (lastupdate.txt)
# que n'importe quel lot passé par son horodatage exact (voir backfill()).
BASE_URL = "http://data.gdeltproject.org/gdeltv2"
LASTUPDATE = f"{BASE_URL}/lastupdate.txt"

# ── Codebook GDELT 2.0 Event : les 61 colonnes, DANS L'ORDRE, du fichier brut
# TAB-séparé et SANS en-tête. C'est LE piège de cette source : sans ces noms,
# le CSV est illisible. Référence : GDELT 2.0 Event Codebook (CAMEO).
GDELT_COLUMNS = [
    "GLOBALEVENTID",           # 0  identifiant unique de l'événement
    "SQLDATE",                 # 1  date de l'événement, format YYYYMMDD
    "MonthYear",               # 2  YYYYMM
    "Year",                    # 3  YYYY
    "FractionDate",            # 4  date en fraction d'année
    "Actor1Code",              # 5  code CAMEO composite de l'acteur 1
    "Actor1Name",              # 6  nom de l'acteur 1
    "Actor1CountryCode",       # 7  pays de l'acteur 1 (CAMEO 3 lettres)
    "Actor1KnownGroupCode",    # 8
    "Actor1EthnicCode",        # 9
    "Actor1Religion1Code",     # 10
    "Actor1Religion2Code",     # 11
    "Actor1Type1Code",         # 12  rôle/type de l'acteur 1 (GOV, MIL, REB…)
    "Actor1Type2Code",         # 13
    "Actor1Type3Code",         # 14
    "Actor2Code",              # 15
    "Actor2Name",              # 16
    "Actor2CountryCode",       # 17  pays de l'acteur 2
    "Actor2KnownGroupCode",    # 18
    "Actor2EthnicCode",        # 19
    "Actor2Religion1Code",     # 20
    "Actor2Religion2Code",     # 21
    "Actor2Type1Code",         # 22
    "Actor2Type2Code",         # 23
    "Actor2Type3Code",         # 24
    "IsRootEvent",             # 25
    "EventCode",               # 26  code d'action CAMEO (ex. '190' = usage force)
    "EventBaseCode",           # 27  code CAMEO parent
    "EventRootCode",           # 28  racine CAMEO (01..20)
    "QuadClass",               # 29  1=verbal coop 2=matériel coop 3=verbal confl 4=matériel confl
    "GoldsteinScale",          # 30  impact théorique sur la stabilité [-10, +10]
    "NumMentions",             # 31  nb de mentions dans le lot (signal de couverture)
    "NumSources",              # 32  nb de sources distinctes
    "NumArticles",             # 33  nb d'articles distincts
    "AvgTone",                 # 34  ton moyen des articles [-100, +100]
    "Actor1Geo_Type",          # 35
    "Actor1Geo_FullName",      # 36
    "Actor1Geo_CountryCode",   # 37
    "Actor1Geo_ADM1Code",      # 38
    "Actor1Geo_ADM2Code",      # 39
    "Actor1Geo_Lat",           # 40
    "Actor1Geo_Long",          # 41
    "Actor1Geo_FeatureID",     # 42
    "Actor2Geo_Type",          # 43
    "Actor2Geo_FullName",      # 44
    "Actor2Geo_CountryCode",   # 45
    "Actor2Geo_ADM1Code",      # 46
    "Actor2Geo_ADM2Code",      # 47
    "Actor2Geo_Lat",           # 48
    "Actor2Geo_Long",          # 49
    "Actor2Geo_FeatureID",     # 50
    "ActionGeo_Type",          # 51  précision géo du lieu d'action (1=pays … 4=ville)
    "ActionGeo_FullName",      # 52
    "ActionGeo_CountryCode",   # 53  pays du lieu d'action (CAMEO 2 lettres FIPS)
    "ActionGeo_ADM1Code",      # 54
    "ActionGeo_ADM2Code",      # 55
    "ActionGeo_Lat",           # 56  latitude du lieu d'action
    "ActionGeo_Long",          # 57  longitude du lieu d'action
    "ActionGeo_FeatureID",     # 58
    "DATEADDED",               # 59  instant d'ajout au flux, format YYYYMMDDHHMMSS (UTC)
    "SOURCEURL",               # 60  URL de l'article source
]
assert len(GDELT_COLUMNS) == 61, "Le codebook GDELT 2.0 Event compte 61 colonnes"

# Sous-ensemble clé conservé en sortie (le reste est écarté pour rester léger).
KEEP = [
    "GLOBALEVENTID", "SQLDATE", "Actor1CountryCode", "Actor2CountryCode",
    "EventCode", "QuadClass", "GoldsteinScale", "NumMentions", "AvgTone",
    "ActionGeo_CountryCode", "ActionGeo_Lat", "ActionGeo_Long",
    "DATEADDED", "SOURCEURL",
]


def resolve_export_url(limiter: net.RateLimiter) -> str:
    """Lit lastupdate.txt et renvoie l'URL du fichier *.export.CSV.zip du dernier lot.

    Chaque ligne vaut « taille hash URL » ; on retient celle de l'export
    (les deux autres = mentions et gkg).

    Piège connu : le fichier export.CSV.zip du tout dernier lot est parfois
    publié quelques minutes après que lastupdate.txt l'annonce (mentions/gkg
    arrivent en premier). On recule alors par pas de 15 min jusqu'à trouver
    un lot déjà disponible, plutôt que d'échouer sur le lot le plus récent.
    """
    text = net.get(LASTUPDATE, limiter=limiter).text
    url = None
    for line in text.splitlines():
        parts = line.split()
        if parts and parts[-1].endswith(".export.CSV.zip"):
            url = parts[-1]
            break
    if url is None:
        raise RuntimeError("Aucune URL export.CSV.zip trouvée dans lastupdate.txt")

    match = re.search(r"/(\d{14})\.export\.CSV\.zip$", url)
    if not match:
        return url
    ts = datetime.strptime(match.group(1), "%Y%m%d%H%M%S")
    for step in range(6):  # jusqu'à 90 min en arrière
        candidate = url.replace(
            match.group(1), (ts - timedelta(minutes=15 * step)).strftime("%Y%m%d%H%M%S")
        )
        limiter.wait()
        try:
            if requests.head(candidate, timeout=15, allow_redirects=True).status_code == 200:
                return candidate
        except requests.RequestException:
            continue
    return url


def fetch_export(url: str, limiter: net.RateLimiter, limit: int) -> pd.DataFrame:
    """Télécharge le zip export, le dézippe en mémoire et lit les `limit`
    premières lignes en TAB-séparé avec les noms du codebook (pas d'en-tête).
    """
    content = net.get(url, limiter=limiter, timeout=60).content
    with zipfile.ZipFile(io.BytesIO(content)) as zf:
        inner = zf.namelist()[0]  # un seul CSV par archive
        with zf.open(inner) as fh:
            # dtype=str : on lit tout en texte puis on type explicitement (les
            # champs GDELT sont irréguliers). QUOTE_NONE : pur TSV, pas de
            # guillemets (les URL contiennent des caractères parasites).
            df = pd.read_csv(
                fh,
                sep="\t",
                header=None,
                names=GDELT_COLUMNS,
                dtype=str,
                nrows=limit,
                quoting=csv.QUOTE_NONE,
                na_values=[""],
                keep_default_na=True,
            )
    return df


def build_output(raw: pd.DataFrame) -> pd.DataFrame:
    """Projette le sous-ensemble clé, type explicitement et dérive year/month/day.

    Partition = year/month/day dérivés de DATEADDED (instant d'ingestion), et NON
    de SQLDATE : dans un même lot 15 min les DATEADDED sont identiques (une
    partition propre et idempotente), alors que les SQLDATE remontent parfois à
    des années (événements anciens re-mentionnés) et fragmenteraient la sortie.
    SQLDATE reste conservé comme colonne pour l'analyse par date d'événement.
    """
    df = raw[KEEP].copy()

    # Entiers (Int64 nullable : certains champs peuvent manquer).
    for c in ("GLOBALEVENTID", "SQLDATE", "QuadClass", "NumMentions"):
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
    # DATEADDED : YYYYMMDDHHMMSS -> garder l'entier + un timestamp UTC propre.
    df["DATEADDED"] = pd.to_numeric(df["DATEADDED"], errors="coerce").astype("Int64")
    # Flottants.
    for c in ("GoldsteinScale", "AvgTone", "ActionGeo_Lat", "ActionGeo_Long"):
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("float64")
    # Chaînes (EventCode CAMEO reste une chaîne : les zéros de tête sont signifiants).
    for c in ("Actor1CountryCode", "Actor2CountryCode", "EventCode",
              "ActionGeo_CountryCode", "SOURCEURL"):
        df[c] = df[c].astype("string")

    # Horodatage UTC propre dérivé de DATEADDED (contrat §2 : type timestamp, UTC).
    dt = pd.to_datetime(df["DATEADDED"].astype("string"),
                        format="%Y%m%d%H%M%S", utc=True, errors="coerce")
    df["dateadded_utc"] = dt
    df["year"] = dt.dt.year.astype("Int64")
    df["month"] = dt.dt.month.astype("Int64")
    df["day"] = dt.dt.day.astype("Int64")
    return df


def build_synthetic(n: int = 200) -> pd.DataFrame:
    """Échantillon SYNTHÉTIQUE au bon schéma (repli hors ligne).

    ⚠ Données FABRIQUÉES, pas GDELT. Utilisé uniquement si le flux est
    injoignable (--offline ou échec réseau) pour que le pipeline reste
    démontrable. Le MANIFEST le signale explicitement.
    """
    import numpy as np
    rng = np.random.default_rng(42)
    countries = ["USA", "CHN", "RUS", "FRA", "UKR", "IRN", "ISR", "IND"]
    fips = ["US", "CH", "RS", "FR", "UP", "IR", "IS", "IN"]
    # EventCode CAMEO plausibles (racines 01..20).
    codes = ["010", "042", "051", "090", "111", "130", "173", "190", "195"]
    idx = rng.integers(0, len(countries), n)
    raw = pd.DataFrame({
        "GLOBALEVENTID": (1_400_000_000 + np.arange(n)).astype(str),
        "SQLDATE": ["20260915"] * n,
        "Actor1CountryCode": [countries[i] for i in idx],
        "Actor2CountryCode": [countries[i] for i in rng.integers(0, len(countries), n)],
        "EventCode": [codes[i] for i in rng.integers(0, len(codes), n)],
        "QuadClass": rng.integers(1, 5, n).astype(str),
        "GoldsteinScale": np.round(rng.uniform(-10, 10, n), 1).astype(str),
        "NumMentions": rng.integers(1, 50, n).astype(str),
        "AvgTone": np.round(rng.uniform(-15, 15, n), 4).astype(str),
        "ActionGeo_CountryCode": [fips[i] for i in idx],
        "ActionGeo_Lat": np.round(rng.uniform(-60, 70, n), 4).astype(str),
        "ActionGeo_Long": np.round(rng.uniform(-160, 160, n), 4).astype(str),
        "DATEADDED": ["20260915140000"] * n,
        "SOURCEURL": ["https://example.org/synthetique"] * n,
    })
    return build_output(raw)


def iter_batch_timestamps(since: datetime, until: datetime):
    """Horodatages alignés sur la grille 15 min de GDELT, entre `since` et `until`
    (bornes incluses, UTC naïf). `since` est ramené au multiple de 15 min
    précédent (GDELT ne publie qu'à :00/:15/:30/:45)."""
    aligned = since - timedelta(
        minutes=since.minute % 15, seconds=since.second, microseconds=since.microsecond
    )
    ts = aligned
    while ts <= until:
        yield ts
        ts += timedelta(minutes=15)


def backfill(
    since: datetime,
    until: datetime,
    limiter: net.RateLimiter,
    limit: int,
    raw_dir: Path,
    max_rows_per_file: int | None,
) -> tuple[pd.DataFrame | None, int, int, int]:
    """Télécharge chaque lot de 15 min entre `since` et `until` via le serveur
    HTTP GDELT (même mécanisme que le flux temps réel, mais à une date choisie
    au lieu de « la dernière ») et les écrit au fil de l'eau.

    Chaque lot a son propre `file_tag` (son horodatage) : un lot manquant ou en
    échec est journalisé et sauté, sans interrompre le reste du backfill ; un
    lot déjà présent (ré-exécution sur une période déjà couverte) est remplacé
    proprement (idempotence par lot, voir writers.py). `limiter` est partagé
    avec le reste du script : le débit public de 1 req/5 s est respecté sur
    toute la durée du backfill, lot manquant compris (retries de net.get).

    Renvoie (dernier DataFrame récupéré ou None, nb de lots OK, nb de lots
    manquants, nb total d'événements écrits) — pour l'échantillon et le résumé
    console, le reste (MANIFEST) est recalculé après coup sur l'état cumulé du
    dossier.
    """
    last_df: pd.DataFrame | None = None
    ok = missing = total_rows = 0
    for ts in iter_batch_timestamps(since, until):
        url = f"{BASE_URL}/{ts:%Y%m%d%H%M%S}.export.CSV.zip"
        try:
            raw = fetch_export(url, limiter, limit)
            df = build_output(raw)
        except Exception as exc:  # 404 (lot pas encore publié / jamais existé), réseau...
            print(f"[SKIP] {ts:%Y-%m-%d %H:%M} UTC indisponible ({exc!s})")
            missing += 1
            continue
        writers.write_parquet_partitioned(
            df, raw_dir, ["year", "month", "day"],
            max_rows_per_file=max_rows_per_file, file_tag=f"{ts:%Y%m%d%H%M%S}",
        )
        ok += 1
        total_rows += len(df)
        last_df = df
        print(f"[OK]   {ts:%Y-%m-%d %H:%M} UTC -> {len(df)} événements")
    return last_df, ok, missing, total_rows


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit", type=int, default=5000,
                    help="nb max de lignes lues dans le lot (démonstration)")
    ap.add_argument("--out", default=str(Path(__file__).resolve().parents[1] / "data"),
                    help="racine data/ (contrat §1) : écrit <out>/raw/gdelt/ et <out>/sample/")
    ap.add_argument("--extracted-at", default=None,
                    help="horodatage d'extraction (UTC) inscrit au MANIFEST ; "
                         "par défaut l'heure courante")
    ap.add_argument("--offline", action="store_true",
                    help="force l'échantillon synthétique (pas d'accès réseau)")
    ap.add_argument("--rows-per-file", type=int, default=None,
                    help="découpe chaque partition en part-NNNNN.parquet de "
                         "N lignes max (défaut : 1 seul fichier par partition)")
    ap.add_argument("--since", default=None,
                    help="backfill HTTP : horodatage UTC de début (ex. 2026-11-28 ou "
                         "2026-11-28T12:00:00) ; sans --until, va jusqu'à maintenant")
    ap.add_argument("--until", default=None,
                    help="backfill HTTP : horodatage UTC de fin (défaut : maintenant)")
    ap.add_argument("--manifest-dir", default=None,
                    help="dossier où écrire MANIFEST.json (défaut : racine du dépôt). "
                         "À changer explicitement pour tester sans toucher au MANIFEST réel.")
    args = ap.parse_args()
    if args.extracted_at is None:
        args.extracted_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    out_base = Path(args.out)
    raw_dir = out_base / "raw" / "gdelt"
    sample_dir = out_base / "sample"
    repo_root = Path(args.manifest_dir) if args.manifest_dir else Path(__file__).resolve().parents[1]

    since = datetime.fromisoformat(args.since) if args.since else None
    until = (
        datetime.fromisoformat(args.until) if args.until
        else datetime.now(timezone.utc).replace(tzinfo=None) if since
        else None
    )

    # Débit public GDELT = 1 requête / 5 s -> RateLimiter(min_interval=5).
    limiter = net.RateLimiter(min_interval=5)

    synthetic = args.offline
    source_url = "(synthétique)"
    already_written = False

    if args.offline:
        df = build_synthetic()
    elif since is not None:
        df, ok, missing, total_rows = backfill(
            since, until, limiter, args.limit, raw_dir, args.rows_per_file
        )
        already_written = ok > 0
        source_url = (
            f"backfill HTTP {since:%Y-%m-%d %H:%M} -> {until:%Y-%m-%d %H:%M} UTC "
            f"({ok} lots OK, {missing} indisponibles, {total_rows} événements)"
        )
        if df is None:
            print("[WARN] aucun lot récupéré sur la période demandée. "
                  "Repli sur échantillon SYNTHÉTIQUE.")
            synthetic = True
            df = build_synthetic()
    else:
        try:
            url = resolve_export_url(limiter)
            source_url = url
            raw = fetch_export(url, limiter, args.limit)
            df = build_output(raw)
        except Exception as exc:  # réseau coupé, quota, format inattendu
            print(f"[WARN] flux GDELT injoignable ({exc!s}). "
                  f"Repli sur échantillon SYNTHÉTIQUE.")
            synthetic = True
            df = build_synthetic()

    if not already_written:
        # Identifiant du LOT (le DATEADDED du batch de 15 min), pas de la partition :
        # plusieurs lots tombent dans la même partition year=/month=/day= au fil des
        # exécutions successives (flux vivant). Sans ce tag, chaque nouveau run
        # effacerait les lots précédents du même jour (voir known_issues.md, point 7).
        batch_ids = df["DATEADDED"].dropna().unique()
        file_tag = str(int(batch_ids[0])) if len(batch_ids) else "unknown"
        writers.write_parquet_partitioned(
            df, raw_dir, ["year", "month", "day"],
            max_rows_per_file=args.rows_per_file, file_tag=file_tag,
        )

    sample_dir.mkdir(parents=True, exist_ok=True)
    df.head(1000).to_parquet(sample_dir / "gdelt_sample.parquet", index=False)

    date_from, date_to = manifest.date_range_from_partitions(raw_dir)
    notes = (
        "Lot temps réel GDELT 2.0 Event (rafraîchi toutes les 15 min, sans clé). "
        "Partition sur DATEADDED (instant d'ingestion) ; SQLDATE = date événement, "
        "conservée en colonne. NumMentions/AvgTone = SIGNAL DE COUVERTURE médiatique, "
        "PAS vérité terrain. Historique complet -> BigQuery gdelt-bq.gdeltv2 (borné, "
        "jamais SELECT *)."
    )
    if since is not None:
        notes += f" Dernier run : {source_url}."
    if synthetic:
        notes = "⚠ ÉCHANTILLON SYNTHÉTIQUE (données fabriquées, non-GDELT) — " + notes

    man = manifest.build_manifest(
        source="gdelt",
        subject_code="E",
        extracted_at_utc=args.extracted_at,
        date_from=date_from,
        date_to=date_to,
        partition_scheme="year/month/day",
        record_count=manifest.count_rows(raw_dir),  # cumulé : plusieurs lots/jour s'accumulent
        data_dir=raw_dir,
        known_issues_count=7,
        notes=notes,
    )
    manifest.write_manifest(man, repo_root)

    tag = "SYNTHÉTIQUE" if synthetic else "RÉEL"
    print(f"[OK · {tag}] -> {raw_dir}")
    print(f"     source   : {source_url}")
    print(f"     cumulé   : {man['record_count']} événements, {man['date_range']}, "
          f"{man['file_count']} fichiers, {man['total_bytes']} octets")


if __name__ == "__main__":
    main()
