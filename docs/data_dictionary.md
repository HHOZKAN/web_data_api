# Dictionnaire de données — `gdelt`

> Une ligne par champ de la sortie `data/raw/gdelt/`. Avec le `MANIFEST.json`, ce
> document doit suffire à M2 pour travailler **sans lire le code d'ingestion**
> (contrat M1 → M2, §4).

**Source :** GDELT 2.0 Event Database (fichiers CSV publics, lots de 15 min, sans clé) · **Code sujet :** E · **Format :** Parquet (snappy) · **Partition :** `year/month/day` (sur `DATEADDED`) · **Fenêtre ingérée :** du **16 au 19 octobre 2026** (4 jours UTC complets, figée)

Le fichier brut GDELT compte **61 colonnes TAB-séparées SANS en-tête** (codebook CAMEO). Elles sont nommées explicitement à l'ingestion (`GDELT_COLUMNS` dans `ingestion/ingest_gdelt.py`), puis seul le sous-ensemble clé ci-dessous est conservé et typé.

## Champs

Taux de nuls et distributions mesurés sur le lot ingéré (365 707 lignes, run du 2026-12-02).

| Champ | Type | Unité | Nullable | Exemple | Description | Particularité / piège source |
|---|---|---|---|---|---|---|
| `GLOBALEVENTID` | int64 | — | non | `1335255174` | Identifiant unique de l'événement | Croissant ≈ ordre d'ajout au flux. Aucun doublon dans le lot. |
| `SQLDATE` | int64 | date `YYYYMMDD` | non | `20261017` | Date de l'**événement** décrit | ⚠ ≠ date d'ingestion : s'étale du **2016-10-18 au 2026-10-19** (événements anciens re-mentionnés par la presse). Entier brut, pas un type date. |
| `Actor1CountryCode` | string | code CAMEO 3 lettres | oui (**43,7 %**) | `GBR` | Pays de l'acteur 1 (l'initiateur de l'action) | Nul = acteur non rattaché à un pays, **pas** « monde ». |
| `Actor2CountryCode` | string | code CAMEO 3 lettres | oui (**55,9 %**) | `AUS` | Pays de l'acteur 2 (la cible de l'action) | Encore plus souvent nul que l'acteur 1 (action sans cible identifiée). |
| `EventCode` | string | code CAMEO | non | `070` | Type d'action selon la taxonomie CAMEO (ex. `010` = déclaration, `042` = visite, `190` = usage de la force) | **Chaîne**, jamais entier : les zéros de tête comptent (`010` ≠ `10`). 3 chiffres (96,9 %) ou 4 chiffres (sous-code, 3,1 %). |
| `QuadClass` | int64 | catégorie 1–4 | non | `2` | Grande classe de l'action : 1 = coopération verbale · 2 = coopération matérielle · 3 = conflit verbal · 4 = conflit matériel | Agrégat grossier d'`EventCode`. Très déséquilibré : 1 = **61,7 %**, 2 = 11,0 %, 3 = 13,9 %, 4 = 13,5 %. |
| `GoldsteinScale` | float64 | score [-10, +10] | oui (aucun nul sur ce lot, rare dans la source) | `7.0` | Impact théorique de ce type d'action sur la stabilité d'un pays | Valeur **fixe par `EventCode`** (barème), pas une mesure de l'intensité réelle de l'événement. |
| `NumMentions` | int64 | nb de mentions | non | `4` | Nombre de mentions de l'événement dans les articles du lot où il est apparu | ⚠ **Signal de couverture médiatique**, pas d'importance réelle. Très asymétrique : médiane 4, 99ᵉ centile 18, max 222. |
| `AvgTone` | float64 | score [-100, +100] | non | `-1.62` | Ton moyen des articles qui mentionnent l'événement (négatif = ton négatif) | ⚠ Sentiment de la **presse**, biaisé (langue, pays sur-couverts). Observé entre -38,9 et +28,6. |
| `ActionGeo_CountryCode` | string | code **FIPS** 2 lettres | oui (**2,6 %**) | `RP` (Philippines) | Pays du lieu où l'action se déroule | ⚠ **FIPS ≠ CAMEO** : ne jamais joindre avec `Actor*CountryCode` sans table de correspondance (`RP` FIPS = `PHL` CAMEO). |
| `ActionGeo_Lat` | float64 | degrés décimaux (WGS84) | oui (**2,6 %**) | `16.45` | Latitude du lieu de l'action | Nul si lieu non géocodé. Précision variable : centroïde du pays si seul le pays est connu. |
| `ActionGeo_Long` | float64 | degrés décimaux (WGS84) | oui (**2,6 %**) | `120.55` | Longitude du lieu de l'action | Idem latitude. |
| `DATEADDED` | int64 | `YYYYMMDDHHMMSS` (UTC) | non | `20261017034500` | Instant d'**ajout au flux GDELT** (= horodatage du lot de 15 min) | Base de la partition. Toujours un multiple de 15 min, ici de `20261016000000` à `20261019234500`. Entier brut gardé pour traçabilité. |
| `SOURCEURL` | string | URL | non | `https://islandsbusiness.com/news-break/…` | URL d'un article ayant rapporté l'événement | Une seule URL par événement même s'il y a plusieurs sources. **81 % de valeurs répétées** : un article génère plusieurs événements (68 876 URL distinctes). |
| `dateadded_utc` | timestamp (UTC) | — | non | `2026-10-17T03:45:00Z` | `DATEADDED` converti en vrai timestamp UTC | Colonne dérivée (contrat §2 : horodatage typé, en UTC). **C'est la colonne à utiliser** pour toute analyse temporelle de l'ingestion. |
| `year` | int (clé de partition) | — | non | `2026` | Année d'ajout au flux | ⚠ **Absente des fichiers** : portée par le nom de dossier `year=…`. Reconstruite à la lecture du dossier entier (pandas/pyarrow la typent en `category`, à recaster en entier si besoin). |
| `month` | int (clé de partition) | — | non | `10` | Mois d'ajout au flux | Idem `year` (dossier `month=…`, sans zéro initial). |
| `day` | int (clé de partition) | — | non | `17` | Jour d'ajout au flux | Idem `year` (dossier `day=…`, sans zéro initial). Valeurs : 16, 17, 18, 19. |

## Organisation des fichiers

```
data/raw/gdelt/year=2026/month=10/day=16/part-00000.parquet … part-00003.parquet
                                 /day=17/part-00000.parquet … part-00002.parquet
                                 /day=18/part-00000.parquet … part-00002.parquet
                                 /day=19/part-00000.parquet … part-00003.parquet
```

- **Une partition = un jour UTC de `DATEADDED`** (96 lots de 15 min, de 00:00 à 23:45).
- Dans chaque jour, les fichiers `part-00000`, `part-00001`… contiennent **30 000 lignes maximum**, dans l'ordre chronologique des lots (ex. `day=16/part-00000` couvre 00:00 → 06:45). Un lot peut être à cheval sur deux fichiers : toujours lire le **dossier entier** (`pd.read_parquet("data/raw/gdelt")` ou `spark.read.parquet(...)`), jamais un fichier isolé.
- Une ré-exécution **remplace** entièrement la partition du jour réécrit (pas de doublons). La fenêtre étant figée, deux runs produisent le même lot.

## Échantillon versionné

| Fichier | Contenu |
|---|---|
| `data/sample/gdelt_sample.parquet` | **1 000 lignes tirées au hasard** sur toute la fenêtre (graine fixe `random_state=42`, identique d'un run à l'autre), triées par `DATEADDED`. Réparties sur les 4 jours : 303 / 216 / 192 / 289. Même schéma que les données brutes, **plus** les colonnes `year`, `month`, `day` stockées en clair. |
| `data/sample/gdelt_sample.csv` | Le même échantillon en CSV (UTF-8, séparateur `,`, **première ligne = noms des colonnes**, `dateadded_utc` en ISO 8601). ⚠ Relire avec `pd.read_csv(..., dtype={"EventCode": str})` pour garder les zéros de tête. |

## Notes de volumétrie

| | Valeur |
|---|---|
| Lots ingérés | **384 / 384** (4 jours × 96), **aucun manquant** |
| Nombre de lignes | **365 707** |
| Par jour | 16/10 (ven.) = 117 540 · 17/10 (sam.) = 71 409 · 18/10 (dim.) = 64 476 · 19/10 (lun.) = 112 282 — le week-end est ~40 % plus creux |
| Par lot de 15 min | de 287 à 2 540 lignes |
| Période d'**ingestion** (`DATEADDED`) | du 2026-10-16 00:00 au 2026-10-19 23:45 UTC |
| Période des **événements** (`SQLDATE`) | du 2016-10-18 au 2026-10-19 |
| Taille sur disque | **~11,4 Mo** (14 fichiers Parquet snappy, ~31 octets / ligne, ~2,8 Mo / jour) |
| Volume **cible** (échelle M2) | **100 M+ événements** depuis le 19/02/2015 (+ 300 M+ mentions, base GKG de plusieurs To), via BigQuery `gdelt-bq.gdeltv2` avec requêtes bornées par date (jamais `SELECT *`) |

Voir `MANIFEST.json` (racine du dépôt) pour la carte d'identité complète de ce run.

## Conventions

- Tous les horodatages sont en **UTC**. `dateadded_utc` est la seule colonne timestamp typée ; `SQLDATE` et `DATEADDED` restent des entiers bruts pour traçabilité.
- Valeurs manquantes = `null`. Aucune valeur sentinelle (`0`, `-1`, `""`) n'est utilisée.
- **Deux axes de temps à ne pas confondre** : `DATEADDED` / `dateadded_utc` (quand GDELT l'a vu) et `SQLDATE` (quand l'événement a eu lieu). La partition et toute découpe train/test se font sur `DATEADDED`. Pour une analyse par date d'événement, re-partitionner sur `SQLDATE` en aval.
- `NumMentions`, `AvgTone` et `GoldsteinScale` sont des **signaux de couverture médiatique**, jamais une vérité terrain (voir `known_issues.md`, point 1, crucial pour M3).
- `EventCode` reste une **chaîne** : ne jamais le caster en entier.
- Licence : libre d'usage avec attribution **« The GDELT Project »**.
