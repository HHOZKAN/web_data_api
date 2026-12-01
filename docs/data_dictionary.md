# Dictionnaire de données — `gdelt`

**Source :** GDELT 2.0 Event Database (flux CSV temps réel, sans clé) · **Code sujet :** E · **Format :** Parquet · **Partition :** `year/month/day`

Le fichier brut GDELT compte **~61 colonnes TAB-séparées SANS en-tête** (codebook CAMEO). On les nomme explicitement à l'ingestion (voir `GDELT_COLUMNS` dans `ingestion/ingest_gdelt.py`), puis on ne conserve que le sous-ensemble clé ci-dessous.

| Champ | Type | Unité | Nullable | Exemple | Description | Particularité / piège source |
|---|---|---|---|---|---|---|
| `GLOBALEVENTID` | int64 | — | non | `1313734346` | Identifiant unique de l'événement | Monotone croissant ≈ ordre d'ajout au flux |
| `SQLDATE` | int64 | date `YYYYMMDD` | non | `20250715` | Date de l'**événement** | ⚠ ≠ date d'ingestion ; remonte souvent à des mois/années (re-mentions) |
| `Actor1CountryCode` | string | code CAMEO 3 l. | oui | `USA` | Pays de l'acteur 1 | **Souvent vide** : acteur non résolu |
| `Actor2CountryCode` | string | code CAMEO 3 l. | oui | `RUS` | Pays de l'acteur 2 | Idem : fréquemment nul |
| `EventCode` | string | code CAMEO | oui | `190` | Type d'action (CAMEO) | **String** : les zéros de tête sont signifiants (`010` ≠ `10`) |
| `QuadClass` | int64 | 1–4 | oui | `4` | 1=coop. verbale · 2=coop. matérielle · 3=conflit verbal · 4=conflit matériel | Agrégat grossier du `EventCode` |
| `GoldsteinScale` | float64 | [-10, +10] | oui | `-5.0` | Impact théorique de l'action sur la stabilité du pays | Barème **fixe par type d'action**, pas une mesure d'intensité réelle |
| `NumMentions` | int64 | nb mentions | oui | `10` | Nb de mentions de l'événement dans le lot | ⚠ **Signal de COUVERTURE**, pas d'importance réelle |
| `AvgTone` | float64 | [-100, +100] | oui | `-5.6213` | Ton moyen des articles citant l'événement | ⚠ Sentiment de la **presse**, biais linguistique/géographique |
| `ActionGeo_CountryCode` | string | code FIPS 2 l. | oui | `US` | Pays du lieu de l'action | Code **FIPS** (2 lettres) ≠ code acteur CAMEO (3 lettres) |
| `ActionGeo_Lat` | float64 | degrés | oui | `44.6074` | Latitude du lieu d'action | Nul si lieu non géocodé |
| `ActionGeo_Long` | float64 | degrés | oui | `-69.3977` | Longitude du lieu d'action | Nul si lieu non géocodé |
| `DATEADDED` | int64 | `YYYYMMDDHHMMSS` | non | `20260715143000` | Instant d'**ajout au flux** (UTC) | La date « temps réel » ; base de la partition |
| `SOURCEURL` | string | URL | oui | `https://…` | URL de l'article source | Une seule URL même si plusieurs sources |
| `dateadded_utc` | timestamp (UTC) | — | non | `2026-07-15T14:30:00Z` | `DATEADDED` converti en timestamp UTC | Dérivé (contrat §2 : type timestamp, UTC) |
| `year` | int64 | — | non | `2026` | Année d'ingestion (clé de partition) | Dérivée de `DATEADDED` |
| `month` | int64 | — | non | `7` | Mois d'ingestion (clé de partition) | Dérivée de `DATEADDED` |
| `day` | int64 | — | non | `15` | Jour d'ingestion (clé de partition) | Dérivée de `DATEADDED` |

## Notes de volumétrie
> ⚠ À remplir avec les chiffres du **run réel** (sans `--offline`) une fois le
> pipeline pointé vers `data/raw/gdelt/` — voir `MANIFEST.json` généré par ce run.
> Le seul run disponible pour l'instant (`ingestion/sample_output/`) est un
> échantillon **synthétique** (mode `--offline`), non représentatif.

- Lignes ingérées : _(à compléter depuis `MANIFEST.json`)_
- Période d'**ingestion** (partition) : _(à compléter)_
- Étendue des **dates d'événement** (`SQLDATE`) dans ce lot : _(à compléter)_
- Taille : _(à compléter)_
- Volume **cible** (échelle M2) : **100 M+ événements** (depuis 2015) + **300 M+ mentions**, base GKG de **plusieurs To** — via BigQuery `gdelt-bq.gdeltv2`

## Conventions
- Horodatages en **UTC**. `dateadded_utc` est la seule colonne timestamp typée ; `SQLDATE`/`DATEADDED` restent des entiers bruts pour traçabilité.
- **Partition sur `DATEADDED`** (instant d'ingestion), pas sur `SQLDATE` : un lot 15 min tient alors dans une partition propre et idempotente. Pour une analyse par date d'événement, re-partitionner sur `SQLDATE` en aval.
- `NumMentions` / `AvgTone` / `GoldsteinScale` sont des **signaux de couverture médiatique**, jamais une vérité terrain (voir `known_issues.md`, point 1 — crucial pour M3).
- `EventCode` reste une **chaîne** (codebook CAMEO) : ne jamais le caster en entier.
