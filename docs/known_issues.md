# known_issues — gdelt (ce que l'aval doit gérer)

1. **Biais de couverture médiatique (majeur — crucial pour M3).** GDELT mesure ce
   dont la **presse mondiale parle**, pas ce qui se passe réellement. `NumMentions`,
   `NumSources`, `AvgTone` sont un **signal de couverture** : sur-représentation des
   pays et langues sur-couverts (anglophone en tête), pics artificiels sur les gros
   sujets, silence sur les zones peu médiatisées. Toute cible ML (volume de conflits,
   escalade, ton par pays) doit être cadrée comme **« intensité de couverture »**,
   jamais comme fait avéré. Ne pas utiliser GDELT comme vérité terrain.

2. **~61 colonnes SANS en-tête (le grand piège).** Le CSV brut est illisible sans le
   codebook CAMEO. Les noms sont assignés explicitement (`GDELT_COLUMNS`,
   61 colonnes exactement). Un décalage d'une colonne corrompt silencieusement tout
   le jeu — d'où l'`assert len == 61`.

3. **`SQLDATE` (date événement) ≠ `DATEADDED` (date d'ingestion).** Dans un même lot
   15 min, les `SQLDATE` s'étalent sur des mois voire des années (événements anciens
   re-mentionnés), alors que `DATEADDED` est constant. Sur la fenêtre ingérée
   (16 → 19/10/2026), les `SQLDATE` vont du **2016-10-18 au 2026-10-19**. On
   **partitionne sur `DATEADDED`** (partition propre, idempotente). Pour l'analyse
   temporelle des événements, re-partitionner sur `SQLDATE` en aval — et attention
   au mélange des deux axes de temps.

4. **Codes acteur souvent vides.** `Actor1CountryCode` est nul sur **43,7 %** des
   lignes et `Actor2CountryCode` sur **55,9 %** (acteur non rattaché à un pays). Prévoir
   le traitement des nuls avant toute agrégation par pays ; ne pas confondre « pas
   d'acteur » et « acteur = monde ». La géolocalisation de l'action
   (`ActionGeo_*`) n'est nulle que sur 2,6 % des lignes : la préférer pour une
   agrégation géographique.

5. **Deux systèmes de codes pays.** Les acteurs utilisent le code **CAMEO 3 lettres**
   (`USA`, `RUS`), la géo d'action le code **FIPS 2 lettres** (`US`, `RS`). Ne jamais
   joindre `Actor*CountryCode` et `ActionGeo_CountryCode` sans table de correspondance.

6. **Débit public limité + discipline coût BigQuery.** Les fichiers CSV sont servis à
   **1 requête / 5 s** maximum (respecté via `net.RateLimiter(min_interval=5)`), soit
   ~8 min par jour de données. Pour l'historique complet (depuis le 19/02/2015), passer
   par BigQuery `gdelt-bq.gdeltv2` **borné par date** (jamais `SELECT *` : la table fait
   plusieurs To, le coût explose vite). L'API DOC ne couvre qu'une fenêtre glissante
   ~3 mois.

## Pièges observés sur les données (à gérer en M2 / M3)

- **Classes très déséquilibrées.** `QuadClass` = 1 (coopération verbale) représente
  **61,7 %** des lignes ; les conflits matériels (4) seulement 13,5 %. À gérer en M3
  (rééchantillonnage, pondération, métriques adaptées).
- **Volume variable selon le jour de la semaine.** 16/10 (ven.) = 117 540,
  17/10 (sam.) = 71 409, 18/10 (dim.) = 64 476, 19/10 (lun.) = 112 282 : le week-end
  est ~40 % plus creux. Ne pas extrapoler un volume annuel à partir d'un seul jour ;
  normaliser par jour de semaine avant toute comparaison.
- **`SOURCEURL` très répétée.** 81 % des valeurs sont des doublons (68 876 URL
  distinctes pour 365 707 événements) : un même article produit plusieurs événements.
  Ne pas compter les URL comme des articles indépendants.
- **`EventCode` perd ses zéros de tête si on le relit mal.** Il est stocké en chaîne
  dans le Parquet ; en CSV, le relire avec `dtype={"EventCode": str}`.

## Notes de robustesse du pipeline

- **Fenêtre figée, run reproductible.** La fenêtre (16 → 19/10/2026) est fixée dans
  `config/sources.yml` : deux runs produisent le même lot (même échantillon grâce à
  `random_state=42`). Seuls `extracted_at_utc` et `ingestion_commit` changent dans le
  MANIFEST.
- **Ré-exécution = remplacement par jour.** Chaque partition `day=` réécrite est
  supprimée puis recréée (idempotence, contrat §2). On n'ingère donc que des jours
  UTC **complets** : un jour partiel écraserait une version plus complète.
- **Lots manquants.** Un lot introuvable (404 ou coupure réseau, après 5 tentatives)
  est journalisé et sauté, sans arrêter le run ; leur nombre est inscrit dans
  `MANIFEST.notes`. Une mise en veille du poste pendant le run provoque ce type de
  lacune (observé lors d'un run de test fin novembre) : garder le poste éveillé.
- **Mémoire.** Les lots sont accumulés en mémoire puis écrits à la fin du run :
  adapté à quelques jours, pas à plusieurs semaines (écrire jour par jour au-delà).
- **Repli synthétique.** Si aucun lot n'est joignable (`--offline` ou coupure réseau),
  le pipeline génère un échantillon **SYNTHÉTIQUE clairement étiqueté** au bon schéma,
  et le `MANIFEST.notes` le signale (préfixe « ⚠ ÉCHANTILLON SYNTHÉTIQUE »). Ne jamais
  confondre avec des données GDELT réelles.
- **Flux temps réel (non utilisé par le run figé).** `lastupdate.txt` annonce parfois
  un lot dont le fichier `*.export.CSV.zip` n'est publié que plusieurs minutes plus
  tard (404 temporaire). `resolve_export_url` gère ce cas en reculant par pas de
  15 min ; elle reste disponible pour un mode « derniers lots ».
- **Licence.** GDELT est libre d'usage avec **attribution** (« The GDELT Project »).

## État actuel de ce dépôt

- `data/raw/gdelt/` contient un run **réel** : fenêtre du **16 au 19 octobre 2026**,
  **384 lots sur 384, aucun manquant**, **365 707 événements**, 14 fichiers
  `part-0000N.parquet` (~11,4 Mo) — voir `MANIFEST.json`.
- Échantillon versionné : `data/sample/gdelt_sample.parquet` et `.csv` (1 000 lignes
  aléatoires réparties sur les 4 jours).
