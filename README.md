# web_data_api — M1 Sourcing (sujet E · GDELT 2.0)

Pipeline d'ingestion du sujet **E — GDELT 2.0 Event Database**, conforme au
[Contrat de sortie M1 → M2](docs/OUTPUT_CONTRACT.md).

## Démarrage

```bash
python -m venv .venv && source .venv/bin/activate   # Windows : .venv\Scripts\activate
pip install -r requirements.txt

python ingestion/ingest_gdelt.py --limit 5000
```

Écrit directement `data/raw/gdelt/` (partitionné `year=/month=/day=`), `data/sample/`
(échantillon versionné) et `MANIFEST.json` à la racine — conforme au contrat.
Aucune clé requise (flux CSV public GDELT, licence libre avec attribution — voir
[DATA_LICENSES.md](DATA_LICENSES.md)). Mode hors ligne (pas d'accès réseau) :
ajouter `--offline` pour générer un échantillon **synthétique** clairement étiqueté.

> ⚠ `config/sources.yml` documente les paramètres du sujet (subject_code, fenêtre)
> mais n'est pas encore lu par `ingest_gdelt.py`, qui prend pour l'instant ses
> paramètres en ligne de commande (`--limit`, `--out`, `--offline`,
> `--rows-per-file`, `--since`/`--until`, `--manifest-dir`).

À l'échelle d'un lot de démonstration, une partition tient dans un seul fichier.
Pour une partition volumineuse (amorçage historique), `--rows-per-file N` découpe
en plusieurs `part-00000.parquet`, `part-00001.parquet`… comme l'exige le contrat §2.

## Jeu de données de référence du groupe (backfill figé)

Le flux `lastupdate.txt` change toutes les 15 min : relancer `ingest_gdelt.py` sans
option donne donc un lot différent à chaque run. Pour que **tout le groupe
travaille sur exactement les mêmes données**, utiliser le backfill HTTP sur une
période figée plutôt que le mode temps réel :

```bash
python ingestion/ingest_gdelt.py --since 2026-11-29T00:00:00 --until 2026-12-01T23:59:59
```

Cette commande re-télécharge tous les lots de 15 min publiés par GDELT sur cette
période exacte (pas besoin de BigQuery ni de clé) et reproduit à l'identique le
jeu de référence du groupe : **220 970 événements, 251 fichiers Parquet sur 3
partitions (`year=2026/month=11/day=29`, `day=30`, `month=12/day=1`)** — voir
le détail dans [docs/data_dictionary.md](docs/data_dictionary.md). Chaque membre
du groupe peut la relancer à l'identique, dans n'importe quel ordre : l'écriture
est idempotente par lot (voir `docs/known_issues.md`, point 7).

## Contenu

| Élément | Rôle |
|---|---|
| `ingestion/ingest_gdelt.py` | Pipeline d'ingestion GDELT (flux temps réel, sans clé). |
| `src/filrouge/` | Bibliothèque partagée (HTTP robuste, écriture Parquet, MANIFEST). |
| `config/sources.yml` | Paramètres du sujet — aucun secret. |
| `data/raw/gdelt/` | Sortie Parquet partitionnée `year=/month=/day=` (git-ignorée). |
| `docs/data_dictionary.md` | Dictionnaire de données. |
| `docs/known_issues.md` | Lacunes, biais et pièges connus de la source. |
| `MANIFEST.json` | Carte d'identité générée automatiquement à chaque run. |
| `docs/OUTPUT_CONTRACT.md` | Contrat de sortie M1 → M2 (référence). |

## Licence / attribution

GDELT est libre d'usage moyennant attribution : **« The GDELT Project »**.
