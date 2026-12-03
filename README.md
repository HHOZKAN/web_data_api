# web_data_api — M1 Sourcing (sujet E · GDELT 2.0)

Pipeline d'ingestion du sujet **E — GDELT 2.0 Event Database**, conforme au
[Contrat de sortie M1 → M2](docs/OUTPUT_CONTRACT.md).

## Prérequis

- **Python 3.11 ou plus récent** (environnement de référence : Python 3.14).
- Les dépendances doivent être installées **dans le Python qui lance le
  pipeline**. Avec plusieurs Python sur la machine (Anaconda, Homebrew,
  python.org…), utiliser un environnement virtuel comme ci-dessous. Le pipeline
  vérifie la présence de `pyarrow` au démarrage et s'arrête immédiatement s'il
  manque, avant tout téléchargement.

## Ré-exécuter l'ingestion (contrat §6)

Depuis un dépôt fraîchement cloné, à la racine de `web_data_api/` :

```bash
python -m venv .venv && source .venv/bin/activate   # Windows : .venv\Scripts\activate
python -m pip install -r requirements.txt           # versions exactes : requirements-lock.txt
cp .env.example .env          # GDELT : aucune clé requise, le fichier reste vide de secrets
python ingestion/ingest_gdelt.py --config config/sources.yml
```

La dernière commande télécharge la fenêtre **figée** du **16 au 19 octobre 2026**
(4 jours UTC complets, 384 lots de 15 min) et produit :

| Sortie | Contenu |
|---|---|
| `data/raw/gdelt/year=/month=/day=/part-0000N.parquet` | Données brutes partitionnées par jour, fichiers de 30 000 lignes max (git-ignorées) |
| `data/sample/gdelt_sample.parquet` | Échantillon versionné : 1 000 lignes tirées au hasard sur la fenêtre (graine fixe) |
| `data/sample/gdelt_sample.csv` | Le même échantillon en CSV, avec en-tête de colonnes |
| `MANIFEST.json` | Carte d'identité du lot (volumes, période, commit, lots manquants ou tronqués) |

**Durée.** Le débit public de GDELT est limité à 1 requête toutes les 5 s, soit
32 min au minimum pour 384 lots. En pratique, compter **30 min à plus d'une
heure** selon la réactivité des serveurs GDELT (les lots en échec sont retentés
jusqu'à 5 fois). Une ligne de progression avec une estimation du temps restant
s'affiche toutes les 12 lots.

**Relance après échec.** Les zips téléchargés sont gardés dans
`data/cache/gdelt/` (git-ignoré) : une relance ne retélécharge que les lots
absents du cache. `--no-cache` désactive ce comportement.

La fenêtre étant figée et l'échantillon tiré avec une graine fixe, deux runs
produisent le même lot ; seuls `extracted_at_utc` et `ingestion_commit` changent
dans le MANIFEST.

**Paramètres** : `config/sources.yml` (fenêtre `date_from`/`date_to`, `limit`,
`max_rows_per_file`…). Une option en ligne de commande prime sur le fichier, par
exemple `--start 2026-10-16 --days 1` pour un seul jour (8 min au minimum).

**Mode hors ligne** : `--offline` génère un échantillon **synthétique**, écrit à
part dans `data/synthetic/` (git-ignoré) avec son propre MANIFEST. Il ne touche
ni aux vraies données, ni au `MANIFEST.json` racine. Sans cette option, si
GDELT est injoignable, le pipeline s'arrête avec une erreur au lieu de produire
des données fictives.

> Garder le poste branché et sans mise en veille pendant le run : une coupure
> réseau fait sauter des lots (signalés comme manquants dans le MANIFEST).

## Tests

```bash
python -m pip install -r requirements-dev.txt
python -m pytest
```

Les tests n'utilisent pas le réseau : lecture d'un lot, typage, cache, lot
illisible ou tronqué, idempotence des partitions, cohérence du MANIFEST.

## Contenu

| Élément | Rôle |
|---|---|
| `ingestion/ingest_gdelt.py` | Pipeline d'ingestion GDELT (fichiers CSV publics, sans clé). |
| `src/filrouge/` | Bibliothèque partagée (HTTP robuste, écriture Parquet partitionnée, MANIFEST). |
| `tests/` | Tests du pipeline (`pytest`, sans réseau). |
| `config/sources.yml` | Paramètres du sujet, lus via `--config` — aucun secret. |
| `requirements.txt` / `requirements-lock.txt` | Dépendances (bornes) / versions exactes de l'environnement de référence. |
| `.env.example` | Modèle de fichier de secrets (vide pour GDELT). `.env` est git-ignoré. |
| `data/raw/gdelt/` | Sortie Parquet partitionnée `year=/month=/day=` (git-ignorée). |
| `data/sample/` | Échantillon versionné (Parquet + CSV). |
| `docs/data_dictionary.md` | Dictionnaire de données (version tableur : `docs/data_dictionary.xlsx`). |
| `docs/known_issues.md` | Lacunes, biais et pièges connus de la source. |
| `MANIFEST.json` | Carte d'identité générée automatiquement à chaque run. |
| `docs/OUTPUT_CONTRACT.md` | Contrat de sortie M1 → M2 (référence). |

## Licence / attribution

GDELT est libre d'usage moyennant attribution : **« The GDELT Project »**
(voir [DATA_LICENSES.md](DATA_LICENSES.md)).
