# Dictionnaire de données — GDELT 2.0 Event (sujet E)

## 1. Objet et périmètre

Ce dictionnaire décrit les données produites par notre pipeline d'ingestion
(`ingestion/ingest_gdelt.py`) dans `data/raw/gdelt/`. Il doit permettre d'exploiter les données sans consulter le code d'ingestion, en complément de `MANIFEST.json`.

| Élément | Valeur |
|---|---|
| Source | GDELT 2.0 Event Database, fichiers `*.export.CSV.zip` publiés toutes les 15 minutes |
| Accès | Public, sans authentification ; licence libre avec attribution « The GDELT Project » |
| Fenêtre collectée | 16/10/2026 00:00 → 19/10/2026 23:45 UTC (4 jours complets, fenêtre fixe) |
| Granularité | Une ligne = un événement (triplet acteur 1 → action → acteur 2) |
| Clé primaire | `GLOBALEVENTID` (unicité vérifiée sur le lot) |
| Format | Parquet |
| Partitionnement | `year=/month=/day=`, dérivé de `DATEADDED` |
| Volume | 365 707 lignes, 14 fichiers, 11,4 Mo |

Les fichiers source comportent 61 colonnes séparées par des tabulations et
dépourvues d'en-tête. Nous les nommons à la lecture à partir du codebook
officiel GDELT 2.0 Event, puis nous conservons 18 colonnes. Les colonnes non conservées sont listées en section 4.

## 2. Schéma


| Champ | Type | Unité | Nullable | Exemple | Description | Particularité source |
|---|---|---|---|---|---|---|
| `GLOBALEVENTID` | int64 | — | non | `1328205214` | Identifiant unique de l'événement | Séquentiel dans l'ordre d'ajout |
| `SQLDATE` | int64 | `YYYYMMDD` | non | `20261017` | Date de survenue de l'événement | Différente de la date d'ingestion ; stockée en entier |
| `Actor1CountryCode` | string | code CAMEO, 3 lettres | oui | `USA` | Pays de l'acteur à l'origine de l'action | Nul si l'acteur n'est pas rattaché à un pays |
| `Actor2CountryCode` | string | code CAMEO, 3 lettres | oui  | `GBR` | Pays de l'acteur visé par l'action | Nul si pas de cible ou cible non rattachée à un pays |
| `EventCode` | string | code CAMEO, 3 ou 4 chiffres | non | `042` | Type d'action | Zéros de tête significatifs : ne pas convertir en entier |
| `QuadClass` | int64 | catégorie 1–4 | non | `1` | Famille d'action (coopération / conflit, verbal / matériel) | |
| `GoldsteinScale` | double | score [-10 ; +10] | non  | `1.0` | Impact théorique du type d'action sur la stabilité | Barème fixe par `EventCode`, pas une mesure de l'événement |
| `NumMentions` | int64 | nombre de mentions | non | `4` | Mentions de l'événement dans les documents du lot | Mesure de couverture médiatique |
| `AvgTone` | double | score [-100 ; +100] | non | `-1.93` | Ton moyen des documents qui mentionnent l'événement | Mesure de couverture médiatique |
| `ActionGeo_CountryCode` | string | code FIPS 10-4, 2 lettres | oui | `US` | Pays du lieu de l'action | Norme différente de `Actor*CountryCode` |
| `ActionGeo_Lat` | double | degrés décimaux, WGS84 | oui | `35.6411` | Latitude du lieu de l'action | |
| `ActionGeo_Long` | double | degrés décimaux, WGS84 | oui | `7.4727` | Longitude du lieu de l'action | Idem latitude |
| `DATEADDED` | int64 | `YYYYMMDDHHMMSS`, UTC | non | `20261017034500` | Horodatage du lot de 15 min contenant l'événement | Clé de partitionnement ; stocké en entier |
| `SOURCEURL` | string | URL | non | `https://…` | URL d'un document ayant rapporté l'événement | |
| `dateadded_utc` | timestamp[us, UTC] | — | non | `2026-10-17T03:45:00Z` | `DATEADDED` converti en horodatage typé | Colonne dérivée par le pipeline |
| `year` | int (partition) | — | non | `2026` | Année de `DATEADDED` | Portée par le nom de dossier, absente des fichiers |
| `month` | int (partition) | — | non | `10` | Mois de `DATEADDED` | Idem ; sans zéro initial |
| `day` | int (partition) | — | non | `17` | Jour de `DATEADDED` | Idem ; sans zéro initial |



## 3. Volumétrie

| Indicateur | Valeur |
|---|---|
| Lots collectés | 384 / 384, aucun manquant |
| Lignes | 365 707 |
| Lignes par jour | 16/10 : 117 540 · 17/10 : 71 409 · 18/10 : 64 476 · 19/10 : 112 282 |
| Taille sur disque | 11,4 Mo, soit environ 2,8 Mo par jour et 31 octets par ligne |



## 4. Conventions

- Tous les horodatages sont exprimés en UTC.
- Les valeurs manquantes sont des `null`.
- `SQLDATE` et `DATEADDED` sont conservés en entiers bruts pour la traçabilité
  avec la source ; `dateadded_utc` est la seule colonne temporelle typée.
- Les codes (`EventCode`, codes pays) sont stockés en chaînes de caractères.

