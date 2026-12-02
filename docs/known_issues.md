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
   re-mentionnés), alors que `DATEADDED` est constant. On **partitionne sur
   `DATEADDED`** (partition propre, idempotente). Pour l'analyse temporelle des
   événements, re-partitionner sur `SQLDATE` en aval — et attention au mélange des
   deux axes de temps.

4. **Codes acteur souvent vides.** Une part significative des lignes ont
   `Actor1CountryCode` nul (acteur non résolu par GDELT). Prévoir le traitement des
   nuls avant toute agrégation par pays ; ne pas confondre « pas d'acteur » et
   « acteur = monde ».

5. **Deux systèmes de codes pays.** Les acteurs utilisent le code **CAMEO 3 lettres**
   (`USA`, `RUS`), la géo d'action le code **FIPS 2 lettres** (`US`, `RS`). Ne jamais
   joindre `Actor*CountryCode` et `ActionGeo_CountryCode` sans table de correspondance.

6. **Débit public limité + discipline coût BigQuery.** Le flux CSV est plafonné à
   **1 requête / 5 s** (respecté ici via `net.RateLimiter(min_interval=5)`). Pour
   l'historique complet, passer par BigQuery `gdelt-bq.gdeltv2` **borné par date**
   (jamais `SELECT *` : la table fait plusieurs To, le coût explose vite). L'API DOC
   ne couvre qu'une fenêtre glissante ~3 mois.

7. **La partition `day=` contient plusieurs lots, pas un seul (piège d'idempotence).**
   Relancer le pipeline toutes les 15 min (usage normal d'un flux vivant) produit
   plusieurs lots **différents** dans la même partition `year=/month=/day=` — une
   seule journée peut contenir 96 lots de 15 min. L'idempotence du contrat §2
   (« une ré-exécution remplace une partition ») s'applique donc au **lot**
   (`DATEADDED` exact), pas à la partition entière : chaque fichier est nommé
   `part-<DATEADDED>-NNNNN.parquet`. Ré-exécuter avec le même lot remplace
   proprement son propre fichier ; un lot différent s'ajoute aux fichiers déjà
   présents sans les effacer. `MANIFEST.json` (`record_count`, dates) reflète donc
   le **cumul** de tous les lots déjà ingérés sous `data/raw/gdelt/`, pas seulement
   le dernier run — à ne pas confondre avec la taille du dernier lot (affichée dans
   la sortie console du script).

## Notes de robustesse du pipeline
- **Flux vivant, sans clé.** `lastupdate.txt` change toutes les 15 min : le nombre de
  lignes et la période varient d'une exécution à l'autre (source « vivante » au sens
  du contrat §6). Deux runs ne sont pas bit-à-bit identiques.
- **Repli synthétique.** Si le flux est injoignable (`--offline` ou coupure réseau),
  le pipeline génère un échantillon **SYNTHÉTIQUE clairement étiqueté** au bon schéma,
  et le `MANIFEST.notes` le signale (préfixe « ⚠ ÉCHANTILLON SYNTHÉTIQUE »). Ne jamais
  confondre avec des données GDELT réelles.
- **Licence.** GDELT est libre d'usage avec **attribution** (« The GDELT Project »).

## État actuel de ce dépôt
- `data/raw/gdelt/` contient un run **réel** (2026-12-01, 1 665 événements, lot
  `DATEADDED` 14:00 UTC) — voir `MANIFEST.json` à la racine.
- Piège rencontré en pratique : le fichier `*.export.CSV.zip` du **tout dernier**
  lot annoncé par `lastupdate.txt` est parfois publié plusieurs minutes après que
  `mentions`/`gkg` le soient déjà (404 temporaire). `resolve_export_url` recule
  alors par pas de 15 min jusqu'à trouver un lot déjà disponible, plutôt que de
  basculer sur l'échantillon synthétique dès le premier échec.
- Deuxième piège rencontré et corrigé : voir point 7 ci-dessus (idempotence par
  lot, pas par partition).
