#!/usr/bin/env python3
"""Référence M1 — Sujet E · GDELT 2.0 Event Database (flux temps réel, sans clé).

Démontre un sourcing conforme au Contrat M1 → M2 sur la source la plus ambitieuse
du fil rouge :
  - consomme le VRAI flux temps réel GDELT 2.0 (fichiers CSV bruts rafraîchis
    toutes les 15 minutes, sans clé, licence libre avec attribution) ;
  - assimile le codebook CAMEO : ~61 colonnes TAB-séparées SANS EN-TÊTE, qu'on
    nomme explicitement (le grand piège de cette source) ;
  - respecte le débit public de 1 requête / 5 s via net.RateLimiter(min_interval=5) ;
  - construit un DataFrame typé, horodatage en UTC, partitionné year/month/day
    (chaque jour découpé en part-00000, part-00001… via max_rows_per_file) ;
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

Amorçage de l'historique complet (100 M+ événements depuis 2015, base GKG de
plusieurs To) : via le dataset public BigQuery `gdelt-bq.gdeltv2` — avec
discipline coût stricte (jamais SELECT *, toujours borné par date). Voir README.
Ici on ingère une fenêtre FIGÉE de jours UTC complets (96 lots de 15 min par
jour), par défaut du 16 au 19 octobre 2026, écrits en fichiers part-00000,
part-00001… dans chaque partition jour.

Lancement (depuis la racine du dépôt, contrat §6) :
    python ingestion/ingest_gdelt.py --config config/sources.yml  # 16 -> 19/10/2026 (30 min à 1 h+)
    python ingestion/ingest_gdelt.py --start 2026-10-16 --days 1  # surcharge : un seul jour
    python ingestion/ingest_gdelt.py --offline   # échantillon synthétique, écrit dans data/synthetic/
"""
from __future__ import annotations

import argparse
import csv
import io
import re
import sys
import time
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))
from filrouge import manifest, net, writers  # noqa: E402

# Point d'entrée du flux temps réel : liste du dernier lot (3 lignes export /
# mentions / gkg, chacune « taille hash URL »).
LASTUPDATE = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"
# Un lot = un fichier par tranche de 15 min, nommé par son horodatage YYYYMMDDHHMMSS.
EXPORT_URL = "http://data.gdeltproject.org/gdeltv2/{}.export.CSV.zip"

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

    Non utilisée par le run sur fenêtre figée (main) : conservée pour un futur
    mode « derniers lots » (voir known_issues.md).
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


def _download(url: str, limiter: net.RateLimiter, cache_dir: Path | None) -> bytes:
    """Renvoie le contenu du zip, depuis le cache local s'il y est déjà.

    Le cache évite de tout retélécharger si le run échoue après le
    téléchargement (ex. écriture Parquet impossible) : une relance ne
    redemande au serveur que les lots absents du cache. L'écriture passe par
    un fichier temporaire pour ne jamais laisser un zip tronqué en cache.
    """
    cached = cache_dir / url.rsplit("/", 1)[-1] if cache_dir else None
    if cached is not None and cached.exists():
        return cached.read_bytes()
    content = net.get(url, limiter=limiter, timeout=60).content
    if cached is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)
        tmp = cached.with_suffix(".part")
        tmp.write_bytes(content)
        tmp.replace(cached)
    return content


def fetch_export(url: str, limiter: net.RateLimiter, limit: int,
                 cache_dir: Path | None = None) -> pd.DataFrame:
    """Télécharge le zip export (ou le relit depuis le cache), le dézippe en
    mémoire et lit les `limit` premières lignes en TAB-séparé avec les noms du
    codebook (pas d'en-tête).

    Si le contenu est illisible, le fichier en cache est supprimé pour qu'une
    relance le retélécharge, puis l'erreur est propagée à l'appelant.
    """
    content = _download(url, limiter, cache_dir)
    try:
        df = _read_export(content, limit)
    except Exception:
        if cache_dir is not None:
            (cache_dir / url.rsplit("/", 1)[-1]).unlink(missing_ok=True)
        raise
    return df


def _read_export(content: bytes, limit: int) -> pd.DataFrame:
    """Lit le CSV contenu dans un zip export GDELT."""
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


PROGRESS_EVERY = 12  # une ligne de progression toutes les 3 h de données


def fetch_days(start: datetime, days: int, limiter: net.RateLimiter, limit: int,
               cache_dir: Path | None = None,
               ) -> tuple[pd.DataFrame, list[str], list[str], list[str]]:
    """Télécharge `days` jours UTC COMPLETS à partir de `start` (minuit UTC),
    soit 96 lots de 15 min par jour (00:00:00 -> 23:45:00).

    Jours complets uniquement : une partition `day=` est remplacée à chaque run
    (idempotence), un jour partiel écraserait donc une version plus complète.

    Toute erreur sur un lot (404 après retries, zip corrompu, CSV illisible…)
    est journalisée et le lot est compté comme manquant : un seul lot
    défectueux ne doit jamais faire perdre le reste du run. Un lot qui atteint
    `limit` lignes est signalé comme tronqué.

    Renvoie (lots concaténés, horodatages lus, horodatages manquants,
    horodatages tronqués).
    """
    frames: list[pd.DataFrame] = []
    ok: list[str] = []
    missing: list[str] = []
    truncated: list[str] = []
    total = days * 96
    t0 = time.monotonic()
    for step in range(total):
        stamp = (start + timedelta(minutes=15 * step)).strftime("%Y%m%d%H%M%S")
        try:
            df = fetch_export(EXPORT_URL.format(stamp), limiter, limit, cache_dir)
        except Exception as exc:  # noqa: BLE001 — isolé au lot, jamais au run
            missing.append(stamp)
            print(f"[SKIP] lot {stamp} indisponible ({type(exc).__name__}: "
                  f"{exc.__cause__ or exc})")
        else:
            frames.append(df)
            ok.append(stamp)
            if len(df) >= limit:
                truncated.append(stamp)
                print(f"[WARN] lot {stamp} tronqué à {limit} lignes "
                      f"(augmenter --limit pour tout lire)")
        done = step + 1
        if done % PROGRESS_EVERY == 0 and done % 96 != 0:
            elapsed = time.monotonic() - t0
            eta = elapsed / done * (total - done)
            print(f"[..]   {done}/{total} lots · {elapsed / 60:.1f} min écoulées · "
                  f"reste ~{eta / 60:.0f} min")
        if done % 96 == 0:
            print(f"[OK]   jour {stamp[:8]} : "
                  f"{sum(s.startswith(stamp[:8]) for s in ok)}/96 lots")
    if not frames:
        raise RuntimeError(f"Aucun lot disponible sur les {days} jour(s) demandés")
    return pd.concat(frames, ignore_index=True), ok, missing, truncated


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


def load_config(path: Path) -> dict:
    """Traduit config/sources.yml en valeurs par défaut des options CLI.

    Priorité : option passée en ligne de commande > sources.yml > défaut du script.
    date_from/date_to -> --start/--days ; output_dir (data/raw/gdelt) -> --out
    (racine data/) ; bloc gdelt: -> --limit, --max-rows-per-file, --offline.
    """
    cfg = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    defaults: dict = {}
    if "date_from" in cfg:
        # str() : YAML lit une date non quotée comme datetime.date.
        defaults["start"] = str(cfg["date_from"])
        if "date_to" in cfg:
            d0 = datetime.strptime(str(cfg["date_from"]), "%Y-%m-%d")
            d1 = datetime.strptime(str(cfg["date_to"]), "%Y-%m-%d")
            defaults["days"] = (d1 - d0).days + 1  # bornes incluses
    if "output_dir" in cfg:
        # output_dir = <racine data>/raw/gdelt ; le script attend la racine data/.
        defaults["out"] = str(REPO_ROOT / Path(cfg["output_dir"]).parents[1])
    for key in ("limit", "max_rows_per_file", "offline"):
        if key in (cfg.get("gdelt") or {}):
            defaults[key] = cfg["gdelt"][key]
    return defaults


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", default="config/sources.yml",
                    help="paramètres du sujet (contrat §6) ; relatif au dossier courant "
                         "ou à la racine du dépôt")
    ap.add_argument("--start", default="2026-10-16",
                    help="premier jour UTC ingéré, AAAA-MM-JJ (fenêtre figée -> run reproductible)")
    ap.add_argument("--days", type=int, default=4,
                    help="nb de jours UTC complets ingérés à partir de --start")
    ap.add_argument("--limit", type=int, default=5000,
                    help="nb max de lignes lues par lot de 15 min")
    ap.add_argument("--max-rows-per-file", type=int, default=30_000,
                    help="taille max d'un fichier part-0000N.parquet dans une partition")
    ap.add_argument("--out", default=str(REPO_ROOT / "data"),
                    help="racine data/ (contrat §1) : écrit <out>/raw/gdelt/ et <out>/sample/")
    ap.add_argument("--extracted-at", default=None,
                    help="horodatage d'extraction (UTC) inscrit au MANIFEST ; "
                         "par défaut l'heure courante")
    ap.add_argument("--offline", action="store_true",
                    help="génère un échantillon SYNTHÉTIQUE (pas d'accès réseau), "
                         "écrit à part dans <out>/synthetic/")
    ap.add_argument("--cache-dir", default=str(REPO_ROOT / "data" / "cache" / "gdelt"),
                    help="dossier où garder les zips téléchargés (relance sans "
                         "retéléchargement) ; git-ignoré")
    ap.add_argument("--no-cache", action="store_true",
                    help="désactive le cache local des zips")

    # 1er passage : seulement --config, pour charger le YAML comme valeurs par
    # défaut ; 2e passage : les options explicites de la ligne de commande priment.
    cfg_path = Path(ap.parse_known_args()[0].config)
    if not cfg_path.is_absolute() and not cfg_path.exists():
        cfg_path = REPO_ROOT / cfg_path
    if not cfg_path.exists():
        ap.error(f"fichier de configuration introuvable : {cfg_path}")
    ap.set_defaults(**load_config(cfg_path))
    args = ap.parse_args()
    # Affichage immédiat des lignes de progression, même redirigées (tee, fichier).
    sys.stdout.reconfigure(line_buffering=True)
    if args.extracted_at is None:
        args.extracted_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[CFG] {cfg_path} -> {args.days} jour(s) à partir du {args.start}")

    # Vérifie le moteur Parquet AVANT de télécharger : sinon l'erreur
    # n'apparaît qu'à l'écriture, après 30 min à 1 h de téléchargement.
    try:
        import pyarrow  # noqa: F401
    except ImportError as exc:
        sys.exit(f"[ERREUR] pyarrow est introuvable dans ce Python ({sys.executable}) : "
                 f"{exc}.\n         Installer les dépendances avec ce même Python : "
                 f"{sys.executable} -m pip install -r requirements.txt")

    synthetic = args.offline
    # Les données synthétiques sont écrites à part (<out>/synthetic/…, avec leur
    # propre MANIFEST) : elles ne doivent jamais se mélanger aux vraies données
    # ni écraser le MANIFEST ou l'échantillon du dernier run réel.
    out_base = Path(args.out) / "synthetic" if synthetic else Path(args.out)
    manifest_root = out_base if synthetic else REPO_ROOT
    raw_dir = out_base / "raw" / "gdelt"
    sample_dir = out_base / "sample"
    cache_dir = None if args.no_cache else Path(args.cache_dir)

    # Débit public GDELT = 1 requête / 5 s -> RateLimiter(min_interval=5).
    limiter = net.RateLimiter(min_interval=5)

    source_url = "(synthétique)"
    lots_note = ""
    if synthetic:
        df = build_synthetic()
    else:
        start = datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        try:
            raw, ok, missing, truncated = fetch_days(
                start, args.days, limiter, args.limit, cache_dir)
        except RuntimeError as exc:
            # Aucun lot lisible : on échoue franchement plutôt que de livrer
            # des données fabriquées à la place des vraies.
            sys.exit(f"[ERREUR] {exc}. Vérifier la connexion réseau, ou lancer "
                     f"avec --offline pour un échantillon synthétique.")
        source_url = (f"{len(ok)} lots ({ok[0]} -> {ok[-1]}), "
                      f"{len(missing)} manquant(s), {len(truncated)} tronqué(s)")
        lots_note = (f"{len(ok)} lots lus, {len(missing)} manquant(s), "
                     f"{len(truncated)} tronqué(s) à {args.limit} lignes. ")
        df = build_output(raw)

    written = writers.write_parquet_partitioned(
        df, raw_dir, ["year", "month", "day"], max_rows_per_file=args.max_rows_per_file)
    sample_dir.mkdir(parents=True, exist_ok=True)
    # Échantillon (contrat §1 : <= 1 000 lignes) tiré au hasard sur toute la
    # fenêtre, pas les 1 000 premières lignes (qui ne couvriraient que le 1er lot).
    # Graine fixe -> même échantillon à chaque run, trié pour rester lisible.
    sample = df.sample(n=min(1000, len(df)), random_state=42).sort_values("DATEADDED")
    sample_path = sample_dir / "gdelt_sample.parquet"
    sample.to_parquet(sample_path, index=False)
    # CSV avant le MANIFEST : le MANIFEST n'est écrit qu'une fois toutes les
    # sorties produites, il ne décrit donc jamais un état incomplet.
    csv_path = export_sample_csv(sample_path)

    dates = df["dateadded_utc"].dropna()
    notes = (
        f"GDELT 2.0 Event, {args.days} jours UTC complets en lots de 15 min (sans clé). "
        + lots_note +
        "Partition sur DATEADDED (instant d'ingestion), fichiers de "
        f"{args.max_rows_per_file} lignes max (part-00000, part-00001…) ; "
        "SQLDATE = date événement, "
        "conservée en colonne. NumMentions/AvgTone = SIGNAL DE COUVERTURE médiatique, "
        "PAS vérité terrain. Historique complet -> BigQuery gdelt-bq.gdeltv2 (borné, "
        "jamais SELECT *)."
    )
    if synthetic:
        notes = "⚠ ÉCHANTILLON SYNTHÉTIQUE (données fabriquées, non-GDELT) — " + notes

    man = manifest.build_manifest(
        source="gdelt",
        subject_code="E",
        extracted_at_utc=args.extracted_at,
        date_from=str(dates.min().date()) if not dates.empty else "n/a",
        date_to=str(dates.max().date()) if not dates.empty else "n/a",
        partition_scheme="year/month/day",
        record_count=len(df),
        data_dir=raw_dir,
        files=written,
        known_issues_count=count_known_issues(),
        notes=notes,
    )
    man_path = manifest.write_manifest(man, manifest_root)

    tag = "SYNTHÉTIQUE" if synthetic else "RÉEL"
    print(f"[OK · {tag}] {len(df)} événements -> {raw_dir}")
    print(f"     source   : {source_url}")
    print(f"     période  : {man['date_range']}")
    print(f"     fichiers : {man['file_count']}  |  octets : {man['total_bytes']}")
    print(f"     sample   : {sample_path} (+ {csv_path.name})")
    print(f"     manifest : {man_path}")


KNOWN_ISSUES = REPO_ROOT / "docs" / "known_issues.md"


def count_known_issues(path: Path = KNOWN_ISSUES) -> int:
    """Nombre de points documentés dans known_issues.md (un titre « ### » par
    point), pour que le MANIFEST reste cohérent avec la documentation."""
    if not path.exists():
        return 0
    return sum(1 for line in path.read_text(encoding="utf-8").splitlines()
               if line.startswith("### "))


def export_sample_csv(sample_path: Path) -> Path:
    """Traduit le sample Parquet en CSV lisible, AVEC en-tête de colonnes.

    Le CSV brut GDELT n'a pas d'en-tête (61 colonnes anonymes) ; ici la première
    ligne porte les noms du codebook (GLOBALEVENTID, SQLDATE…) et des colonnes
    dérivées, pour pouvoir ouvrir le sample dans un tableur sans lire le code.
    Relit le Parquet écrit sur disque : le CSV reflète exactement le sample versionné.
    """
    df = pd.read_parquet(sample_path)
    csv_path = sample_path.with_suffix(".csv")
    df.to_csv(
        csv_path,
        index=False,
        header=True,
        encoding="utf-8",
        date_format="%Y-%m-%dT%H:%M:%SZ",  # dateadded_utc en ISO 8601 UTC
    )
    return csv_path


if __name__ == "__main__":
    main()
