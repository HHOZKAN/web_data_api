# Dictionnaire de données — GDELT 2.0 Event (sujet E)

## 1. Objet et périmètre

Ce dictionnaire décrit les données produites par notre pipeline d'ingestion
(`ingestion/ingest_gdelt.py`) dans `data/raw/gdelt/`. Conformément au contrat
M1 → M2 (§4), il doit permettre à l'équipe M2 d'exploiter les données sans
consulter le code d'ingestion, en complément de `MANIFEST.json`.

| Élément | Valeur |
|---|---|
| Source | GDELT 2.0 Event Database, fichiers `*.export.CSV.zip` publiés toutes les 15 minutes |
| Accès | Public, sans authentification ; licence libre avec attribution « The GDELT Project » |
| Fenêtre collectée | 16/10/2026 00:00 → 19/10/2026 23:45 UTC (4 jours complets, fenêtre fixe) |
| Granularité | Une ligne = un événement (triplet acteur 1 → action → acteur 2) |
| Clé primaire | `GLOBALEVENTID` (unicité vérifiée sur le lot) |
| Format | Parquet, compression snappy |
| Partitionnement | `year=/month=/day=`, dérivé de `DATEADDED` |
| Volume | 365 707 lignes, 14 fichiers, 11,4 Mo |

Les fichiers source comportent 61 colonnes séparées par des tabulations et
dépourvues d'en-tête. Nous les nommons à la lecture à partir du codebook
officiel GDELT 2.0 Event, puis nous conservons 14 colonnes et en dérivons une
quinzième (`dateadded_utc`). Les trois clés de partition s'y ajoutent à la
lecture. Les colonnes non conservées sont listées en section 4.

## 2. Schéma

Statistiques calculées sur l'intégralité du lot (365 707 lignes, collecte du
2 décembre 2026). Le type indiqué est le type physique Parquet.

| Champ | Type | Unité | Nullable | Exemple | Description | Particularité source |
|---|---|---|---|---|---|---|
| `GLOBALEVENTID` | int64 | — | non | `1328492022` | Identifiant unique de l'événement | Séquentiel dans l'ordre d'ajout ; aucun doublon |
| `SQLDATE` | int64 | `YYYYMMDD` | non | `20261017` | Date de survenue de l'événement | Différente de la date d'ingestion ; stockée en entier |
| `Actor1CountryCode` | string | code CAMEO, 3 lettres | oui (43,70 %) | `USA` | Pays de l'acteur à l'origine de l'action | Nul si l'acteur n'est pas rattaché à un pays |
| `Actor2CountryCode` | string | code CAMEO, 3 lettres | oui (55,92 %) | `GBR` | Pays de l'acteur visé par l'action | Nul si pas de cible ou cible non rattachée à un pays |
| `EventCode` | string | code CAMEO, 3 ou 4 chiffres | non | `042` | Type d'action | Zéros de tête significatifs : ne pas convertir en entier |
| `QuadClass` | int64 | catégorie 1–4 | non | `1` | Famille d'action (coopération / conflit, verbal / matériel) | Distribution très déséquilibrée |
| `GoldsteinScale` | double | score [-10 ; +10] | oui (0 % sur le lot) | `1.0` | Impact théorique du type d'action sur la stabilité | Barème fixe par `EventCode`, pas une mesure de l'événement |
| `NumMentions` | int64 | nombre de mentions | non | `4` | Mentions de l'événement dans les documents du lot | Mesure de couverture médiatique |
| `AvgTone` | double | score [-100 ; +100] | non | `-1.93` | Ton moyen des documents qui mentionnent l'événement | Mesure de couverture médiatique |
| `ActionGeo_CountryCode` | string | code FIPS 10-4, 2 lettres | oui (2,59 %) | `US` | Pays du lieu de l'action | Norme différente de `Actor*CountryCode` |
| `ActionGeo_Lat` | double | degrés décimaux, WGS84 | oui (2,62 %) | `35.6411` | Latitude du lieu de l'action | Centroïde du pays si seul le pays est résolu |
| `ActionGeo_Long` | double | degrés décimaux, WGS84 | oui (2,61 %) | `7.4727` | Longitude du lieu de l'action | Idem latitude |
| `DATEADDED` | int64 | `YYYYMMDDHHMMSS`, UTC | non | `20261017034500` | Horodatage du lot de 15 min contenant l'événement | Clé de partitionnement ; stocké en entier |
| `SOURCEURL` | string | URL | non | `https://…` | URL d'un document ayant rapporté l'événement | Une seule URL par événement ; forte répétition |
| `dateadded_utc` | timestamp[us, UTC] | — | non | `2026-10-17T03:45:00Z` | `DATEADDED` converti en horodatage typé | Colonne dérivée par le pipeline |
| `year` | int (partition) | — | non | `2026` | Année de `DATEADDED` | Portée par le nom de dossier, absente des fichiers |
| `month` | int (partition) | — | non | `10` | Mois de `DATEADDED` | Idem ; sans zéro initial |
| `day` | int (partition) | — | non | `17` | Jour de `DATEADDED` | Idem ; sans zéro initial |

## 3. Description détaillée

### 3.1 Identifiant et provenance

`GLOBALEVENTID` est attribué par GDELT de façon séquentielle. Sur le lot, il
varie de 1 328 193 910 à 1 328 791 131, sans doublon. Il peut servir de clé de
dédoublonnage si plusieurs collectes se recouvrent.

`SOURCEURL` contient l'URL d'un seul document, même lorsque l'événement a été
rapporté par plusieurs sources. On compte 68 876 URL distinctes pour
365 707 événements : un même article génère en moyenne 5,3 événements. Le
nombre d'URL distinctes ne doit donc pas être interprété comme un nombre
d'articles indépendants par événement. Toutes les valeurs commencent par
`http`.

### 3.2 Dimension temporelle

Le jeu comporte deux axes temporels distincts.

`DATEADDED` correspond au lot de publication. Il prend exactement 384 valeurs
(4 jours × 96 lots), toutes alignées sur des multiples de 15 minutes, de
`20261016000000` à `20261019234500`. `dateadded_utc` en est la conversion en
`timestamp` UTC. C'est la colonne à utiliser pour les filtres temporels et les
jointures sur la date. Les colonnes `year`, `month` et `day` en sont dérivées.

`SQLDATE` correspond à la date de l'événement tel qu'il est décrit dans
l'article. Elle prend 21 valeurs distinctes, du 18/10/2016 au 19/10/2026. Sa
répartition est la suivante : 99,4 % en 2026, 0,6 % en 2025, et 67 lignes
datées de 2016. Ces dernières correspondent vraisemblablement à des articles
commémoratifs ou rétrospectifs, que GDELT date à l'événement d'origine. Aucune
`SQLDATE` n'est postérieure à la fenêtre de collecte.

Conséquence pour l'aval : une agrégation par `SQLDATE` sur ce lot ne couvre
pas des journées complètes, car les événements d'une date donnée continuent
d'être ajoutés dans les lots ultérieurs. Les analyses par date d'événement
nécessitent une fenêtre de collecte nettement plus large que la période
étudiée.

### 3.3 Acteurs

Les codes pays des acteurs suivent la nomenclature CAMEO, en 3 lettres, proche
de l'ISO 3166-1 alpha-3. On observe 215 valeurs distinctes pour l'acteur 1 et
214 pour l'acteur 2. Les plus fréquentes pour l'acteur 1 sont USA (57 616),
GBR (10 305), ISR (8 244), RUS (7 272) et CAN (6 637).

Le taux de valeurs nulles est élevé : 43,70 % pour l'acteur 1 et 55,92 % pour
l'acteur 2. Une valeur nulle signifie que l'acteur a été identifié sans
rattachement national (organisation, groupe, individu), ou, pour l'acteur 2,
que l'action n'a pas de cible. Elle ne signifie pas « international ». Toute
agrégation par pays d'acteur porte donc sur moins de la moitié du lot ; il
faut l'indiquer explicitement dans les résultats.

### 3.4 Type d'action

`EventCode` suit la taxonomie CAMEO, hiérarchique sur deux niveaux : les deux
premiers chiffres donnent la racine (01 à 20), les suivants la précision. On
observe 220 codes distincts : 96,9 % à 3 chiffres et 3,1 % à 4 chiffres. Les
racines les plus fréquentes sont 04 « consulter » (24,7 %), 01 « déclaration
publique » (14,9 %), 05 « coopération diplomatique » (8,8 %), 02 « appel »
(7,3 %) et 11 « désapprobation » (6,9 %). La racine se déduit par
`EventCode[:2]`, car la colonne `EventRootCode` n'est pas conservée.

`QuadClass` agrège les racines CAMEO en quatre familles :

| Valeur | Famille | Racines CAMEO | Part du lot |
|---|---|---|---|
| 1 | Coopération verbale | 01 à 05 | 61,7 % |
| 2 | Coopération matérielle | 06 à 09 | 11,0 % |
| 3 | Conflit verbal | 10 à 14 | 13,9 % |
| 4 | Conflit matériel | 15 à 20 | 13,5 % |

Ce déséquilibre doit être pris en compte si `QuadClass` sert de variable cible
en M3 : stratification, pondération des classes, métriques adaptées comme le
F1 macro.

`GoldsteinScale` associe à chaque code CAMEO un score fixe compris entre -10 et
+10 (42 valeurs distinctes, médiane 1,0). Il caractérise le type d'action, pas
l'événement : deux événements de même `EventCode` ont toujours le même score.
Il n'apporte donc aucune information au-delà d'`EventCode`.

### 3.5 Indicateurs de couverture médiatique

`NumMentions` compte les mentions de l'événement dans les documents du lot de
15 minutes où il apparaît pour la première fois. Il ne tient pas compte des
mentions ultérieures, qui figurent dans la table *Mentions* de GDELT, non
collectée. La distribution est très asymétrique : médiane 4, 99ᵉ centile 18,
maximum 222. Une transformation logarithmique est à prévoir pour la
modélisation.

`AvgTone` est la moyenne du ton des documents mentionnant l'événement, sur une
échelle théorique de -100 à +100. Les valeurs observées vont de -38,9 à +28,6,
avec une médiane de -1,93 : le ton de la presse est globalement légèrement
négatif.

Ces deux indicateurs mesurent l'attention et le ton des médias, pas
l'importance ni la nature réelle des événements. Ils héritent des biais de
couverture de la source : sur-représentation des pays et des langues les plus
couverts (voir `known_issues.md`, point 1).

### 3.6 Localisation de l'action

`ActionGeo_CountryCode` utilise la norme FIPS 10-4, en 2 lettres, avec
237 valeurs distinctes. Les plus fréquentes sont US (105 089), IN (22 638),
UK (18 434), IS (14 721) et NI (13 314). Cette norme n'est pas compatible avec
les codes CAMEO des acteurs, et certains codes FIPS sont trompeurs : `IS`
désigne Israël et non l'Islande, `NI` le Nigeria et non le Nicaragua, `UK` le
Royaume-Uni (`GBR` côté acteurs). Toute comparaison entre pays de l'acteur et
pays de l'action passe par une table de correspondance FIPS → ISO 3166.

Les coordonnées couvrent l'ensemble du globe (latitude -85,6 à 80,7 ;
longitude -180,0 à 180,0). Leur précision dépend du niveau de résolution du
lieu (ville, région ou pays), indiqué dans la colonne `ActionGeo_Type`, qui
n'est pas conservée. Lorsque seul le pays est résolu, les coordonnées sont
celles de son centroïde, ce qui crée des concentrations artificielles de
points. Les taux de nuls diffèrent légèrement entre le pays (2,59 %) et les
coordonnées (2,62 % et 2,61 %) : quelques lieux ont un pays mais pas de
coordonnées.

### 3.7 Clés de partition

`year`, `month` et `day` ne sont pas stockés dans les fichiers Parquet ; ils
sont encodés dans l'arborescence (`year=2026/month=10/day=17`). Ils sont
reconstitués lors de la lecture du dossier racine, avec le type `category` en
pandas et `dictionary` en pyarrow. Il faut les convertir explicitement en
entiers avant tout calcul. Les valeurs de dossier ne comportent pas de zéro
initial (`month=9`, et non `month=09`).

## 4. Colonnes source non conservées

Nous avons écarté 47 des 61 colonnes du fichier source pour limiter le volume
au périmètre utile au fil rouge. Elles restent disponibles dans les fichiers
source et dans BigQuery (`gdelt-bq.gdeltv2.events`) :

| Groupe | Colonnes | Intérêt potentiel |
|---|---|---|
| Dates redondantes | `MonthYear`, `Year`, `FractionDate` | Aucun (dérivables de `SQLDATE`) |
| Détail des acteurs | `Actor{1,2}Code`, `Name`, `KnownGroupCode`, `EthnicCode`, `Religion{1,2}Code`, `Type{1,2,3}Code` (18 colonnes) | Typologie des acteurs (gouvernement, armée, groupe armé…) |
| Hiérarchie CAMEO | `IsRootEvent`, `EventBaseCode`, `EventRootCode` | Dérivables d'`EventCode`, sauf `IsRootEvent` |
| Couverture | `NumSources`, `NumArticles` | Complément utile à `NumMentions` |
| Géographie des acteurs | `Actor{1,2}Geo_*` (16 colonnes) | Localisation des acteurs |
| Détail du lieu d'action | `ActionGeo_Type`, `FullName`, `ADM1Code`, `ADM2Code`, `FeatureID` | Précision du géocodage, niveau régional |

`NumSources`, `NumArticles`, `IsRootEvent` et `ActionGeo_Type` seraient utiles
en M3. Pour les intégrer, il suffit de les ajouter à la liste `KEEP` du script
d'ingestion et de relancer la collecte.

## 5. Stockage et lecture

```
data/raw/gdelt/year=2026/month=10/day=16/part-00000.parquet … part-00003.parquet
                                 /day=17/part-00000.parquet … part-00002.parquet
                                 /day=18/part-00000.parquet … part-00002.parquet
                                 /day=19/part-00000.parquet … part-00003.parquet
```

Chaque partition contient une journée UTC de `DATEADDED`, découpée en fichiers
de 30 000 lignes au plus, dans l'ordre chronologique des lots. Un lot peut être
réparti sur deux fichiers consécutifs. Il faut donc toujours lire la partition
ou le dossier racine, jamais un fichier isolé :

```python
pd.read_parquet("data/raw/gdelt")            # pandas
spark.read.parquet("data/raw/gdelt")         # Spark
```

Une nouvelle exécution du pipeline supprime puis réécrit chaque partition
concernée. Les partitions sont donc idempotentes : une collecte répétée ne crée
pas de doublons.

## 6. Échantillon versionné

Le dossier `data/raw/` n'est pas versionné. Un échantillon est fourni dans
`data/sample/` pour vérifier le schéma sans le lot complet :

| Fichier | Contenu |
|---|---|
| `gdelt_sample.parquet` | 1 000 lignes tirées aléatoirement sur l'ensemble de la fenêtre (`random_state=42`, tirage reproductible), triées par `DATEADDED`. Répartition par jour : 303 / 216 / 192 / 289. Contrairement aux données partitionnées, `year`, `month` et `day` y sont des colonnes physiques. |
| `gdelt_sample.csv` | Même contenu au format CSV (UTF-8, séparateur virgule, ligne d'en-tête, `dateadded_utc` en ISO 8601). À relire avec `dtype={"EventCode": str}` pour préserver les zéros de tête. |

## 7. Volumétrie

| Indicateur | Valeur |
|---|---|
| Lots collectés | 384 / 384, aucun manquant |
| Lignes | 365 707 |
| Lignes par jour | 16/10 : 117 540 · 17/10 : 71 409 · 18/10 : 64 476 · 19/10 : 112 282 |
| Lignes par lot | min 287 · médiane 876 · max 2 540 |
| Taille sur disque | 11,4 Mo, soit environ 2,8 Mo par jour et 31 octets par ligne |
| Volume de l'historique complet | plus de 100 millions d'événements depuis le 19/02/2015, via BigQuery `gdelt-bq.gdeltv2` |

Le volume du week-end est inférieur d'environ 40 % à celui des jours ouvrés.
Une extrapolation linéaire de la taille observée donne environ 1 Go par an pour
les 14 colonnes conservées.

## 8. Conventions

- Tous les horodatages sont exprimés en UTC.
- Les valeurs manquantes sont des `null` ; aucune valeur sentinelle (`0`, `-1`,
  chaîne vide) n'est utilisée.
- `SQLDATE` et `DATEADDED` sont conservés en entiers bruts pour la traçabilité
  avec la source ; `dateadded_utc` est la seule colonne temporelle typée.
- Les codes (`EventCode`, codes pays) sont stockés en chaînes de caractères.
- Les découpages temporels (entraînement / test) se font sur `DATEADDED`, qui
  reflète l'ordre de disponibilité réel de l'information.
