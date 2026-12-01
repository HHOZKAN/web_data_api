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
> paramètres en ligne de commande (`--limit`, `--out`, `--offline`).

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
