# web_data_api — M1 Sourcing (sujet E · GDELT 2.0)

Pipeline d'ingestion du sujet **E — GDELT 2.0 Event Database**, conforme au
[Contrat de sortie M1 → M2](docs/OUTPUT_CONTRACT.md).

## Ré-exécuter l'ingestion (contrat §6)

Depuis un dépôt fraîchement cloné, à la racine de `web_data_api/` :

```bash
python -m venv .venv && source .venv/bin/activate   # Windows : .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env          # GDELT : aucune clé requise, le fichier reste vide de secrets
python ingestion/ingest_gdelt.py --config config/sources.yml
```

La dernière commande télécharge la fenêtre **figée** du **16 au 19 octobre 2026**
(4 jours UTC complets, 384 lots de 15 min, ~32 min au débit public de 1 requête / 5 s)
et produit :

| Sortie | Contenu |
|---|---|
| `data/raw/gdelt/year=/month=/day=/part-0000N.parquet` | Données brutes partitionnées par jour, fichiers de 30 000 lignes max (git-ignorées) |
| `data/sample/gdelt_sample.parquet` | Échantillon versionné : 1 000 lignes tirées au hasard sur la fenêtre (graine fixe) |
| `data/sample/gdelt_sample.csv` | Le même échantillon en CSV, avec en-tête de colonnes |
| `MANIFEST.json` | Carte d'identité du lot (volumes, période, commit, lots manquants) |

La fenêtre étant figée et l'échantillon tiré avec une graine fixe, deux runs
produisent le même lot ; seuls `extracted_at_utc` et `ingestion_commit` changent
dans le MANIFEST.

**Paramètres** : `config/sources.yml` (fenêtre `date_from`/`date_to`, `limit`,
`max_rows_per_file`…). Une option en ligne de commande prime sur le fichier, par
exemple `--start 2026-10-16 --days 1` pour un seul jour (~8 min).
Mode hors ligne : `--offline` génère un échantillon **synthétique** clairement
étiqueté dans le MANIFEST.

> Garder le poste branché et sans mise en veille pendant le run : une coupure
> réseau fait sauter des lots (signalés comme manquants dans le MANIFEST).

## Contenu

| Élément | Rôle |
|---|---|
| `ingestion/ingest_gdelt.py` | Pipeline d'ingestion GDELT (fichiers CSV publics, sans clé). |
| `src/filrouge/` | Bibliothèque partagée (HTTP robuste, écriture Parquet partitionnée, MANIFEST). |
| `config/sources.yml` | Paramètres du sujet, lus via `--config` — aucun secret. |
| `.env.example` | Modèle de fichier de secrets (vide pour GDELT). `.env` est git-ignoré. |
| `data/raw/gdelt/` | Sortie Parquet partitionnée `year=/month=/day=` (git-ignorée). |
| `data/sample/` | Échantillon versionné (Parquet + CSV). |
| `docs/data_dictionary.md` | Dictionnaire de données. |
| `docs/known_issues.md` | Lacunes, biais et pièges connus de la source. |
| `MANIFEST.json` | Carte d'identité générée automatiquement à chaque run. |
| `docs/OUTPUT_CONTRACT.md` | Contrat de sortie M1 → M2 (référence). |

## Licence / attribution

GDELT est libre d'usage moyennant attribution : **« The GDELT Project »**
(voir [DATA_LICENSES.md](DATA_LICENSES.md)).
