# Contrat de sortie M1 → M2  ·  *le relais qui fait tenir le fil rouge*

> **Premier des trois contrats de relais** du fil rouge (M1→M2 : ce document · M2→M3 : `CONTRACT_M2_to_M3.md` · M3→M4 : `CONTRACT_M3_to_M4.md`). Même patron pour les trois : une arborescence de sortie imposée, une carte d'identité JSON, un schéma documenté, une checklist de relais.

> **À quoi sert ce document.** Il définit **exactement ce que chaque équipe doit produire à la fin de M1 (Sourcing)** — donc **exactement ce que le module M2 (Big Data & Cloud) peut supposer en entrée.** Tant que ce contrat est respecté, l'intervenant M2 peut concevoir et démarrer son module *sans attendre* le rendu des étudiants, et deux équipes sur des sujets différents produisent des sorties de même forme.
>
> **Règle d'or :** M2 ne doit jamais avoir à ouvrir le code d'ingestion de M1 pour comprendre les données. Le `MANIFEST.json` + le dictionnaire de données doivent suffire.

---

## 1. Arborescence de sortie (obligatoire, identique pour tous les sujets)

À la fin de M1, le dépôt de l'équipe **doit** contenir :

```
<repo-equipe>/
├── ingestion/
│   └── ingest_<source>.py        # le pipeline d'ingestion, ré-exécutable en 1 commande
├── config/
│   └── sources.yml               # paramètres (dates, zones, polluants…) — AUCUN secret
├── data/
│   └── raw/<source>/             # données brutes ingérées, partitionnées (voir §2)
│       └── <partition>/part-*.parquet
├── docs/
│   ├── data_dictionary.md        # dictionnaire de données rempli (voir §4)
│   └── known_issues.md           # lacunes, quotas atteints, anomalies observées (voir §5)
├── MANIFEST.json                 # carte d'identité du lot ingéré (voir §3)
└── README.md                     # comment ré-exécuter l'ingestion (voir §6)
```

- Les **secrets** (clés d'API) ne sont **jamais** commités : ils passent par variables d'environnement (`.env` git-ignoré). `config/sources.yml` ne contient que des paramètres non sensibles.
- Le dossier `data/raw/` est **git-ignoré** (volumineux). Ce qui est versionné, c'est le **code**, la **config**, le **dictionnaire**, le **MANIFEST** et un **échantillon** (`data/sample/`, ≤ 1 000 lignes) pour que l'aval vérifie la forme sans télécharger le lot complet.

---

## 2. Format des données brutes

| Règle | Détail |
|---|---|
| **Format** | **Parquet** (colonnaire, compressé) par défaut. `JSONL.gz` toléré **uniquement** pour les sources semi-structurées imbriquées (GH Archive, GDELT GKG) — mais la sortie doit rester lisible par Spark/`pandas`. |
| **Partitionnement** | Obligatoire, par une clé naturelle **déclarée** : `year=/month=/day=` (taxis, HN, GH Archive, GDELT), ou `country=/date=` (OpenAQ). Une partition = un sous-dossier. |
| **Immutabilité** | Une partition écrite n'est plus modifiée. Une ré-exécution **remplace** proprement une partition (idempotence), elle ne l'**append** pas en double. |
| **Encodage / types** | UTF-8. Types explicites (pas de tout-en-`string`). Horodatages en **UTC**, colonne datée en type timestamp, pas en texte libre. |
| **Nommage** | `part-00000.parquet`, `part-00001.parquet`… au sein de chaque partition. |

L'échelle **réelle** est amorcée en M1 (ce n'est pas un jouet) mais c'est **M2** qui traite le volume complet à l'échelle. M1 doit prouver que le pipeline **passe** sur un volume représentatif et documenter la volumétrie visée.

---

## 3. `MANIFEST.json` (la carte d'identité du lot)

Produit **automatiquement** par le pipeline à chaque exécution. Schéma minimal :

```json
{
  "source": "hacker-news",
  "subject_code": "C",
  "extracted_at_utc": "2026-09-15T14:03:22Z",
  "date_range": { "from": "2006-10-09", "to": "2026-09-15" },
  "partition_scheme": "year/month",
  "record_count": 1284533,
  "file_count": 240,
  "total_bytes": 3120456789,
  "schema_version": "1.0",
  "ingestion_commit": "a1b2c3d",
  "known_issues_count": 3,
  "notes": "Historique amorcé via BigQuery ; flux récent via API Firebase."
}
```

> **Pour M2 :** ces champs suffisent à dimensionner le cluster, choisir le partitionnement de traitement et estimer le coût — sans lire une ligne de code d'ingestion.

---

## 4. Dictionnaire de données (`docs/data_dictionary.md`)

Une ligne **par champ** de la sortie. Colonnes obligatoires :

| Champ | Type | Unité | Nullable | Exemple | Description | Particularité source |
|---|---|---|---|---|---|---|
| `pickup_datetime` | timestamp (UTC) | — | non | `2025-03-01T08:14:00Z` | Heure de prise en charge | Fuseau local NY converti en UTC |
| … | … | … | … | … | … | … |

Voir le gabarit vierge : [`data_dictionary_TEMPLATE.md`](data_dictionary_TEMPLATE.md).

---

## 5. `known_issues.md` (ce que l'aval devra gérer)

Liste explicite des pièges détectés à l'ingestion, **pour que M2 ne les redécouvre pas** :
- lacunes (fichiers horaires manquants, jours sans données) ;
- quotas / limites de débit atteints et stratégie retenue ;
- valeurs aberrantes repérées (durées nulles, coordonnées hors zone…) ;
- hétérogénéité (unités, fuseaux, capteurs) ;
- biais connus de la source (couverture médiatique GDELT, communauté anglophone HN…).

---

## 6. Reproductibilité (`README.md` de l'équipe)

Le pipeline se relance en **une commande**, depuis un dépôt fraîchement cloné :

```bash
pip install -r requirements.txt
cp .env.example .env          # renseigner les clés si la source en exige
python ingestion/ingest_<source>.py --config config/sources.yml
```

Critère : sur une **machine neuve**, la commande reproduit un lot conforme au `MANIFEST.json` (aux nouvelles données près pour les sources vivantes).

---

## 7. Checklist de relais — *ce que M2 peut supposer acquis*

L'intervenant M2 démarre son module en tenant pour **garanti** :

- [ ] Données brutes présentes dans `data/raw/<source>/`, au format et partitionnement du §2.
- [ ] `MANIFEST.json` valide et à jour (§3).
- [ ] `docs/data_dictionary.md` rempli (§4).
- [ ] `docs/known_issues.md` renseigné (§5).
- [ ] `ingestion/ingest_<source>.py` ré-exécutable en une commande (§6).
- [ ] Un échantillon versionné (`data/sample/`) permettant de vérifier la forme sans le lot complet.

**Si un item manque, le jalon M1 n'est pas validé** — parce que M2 ne peut pas démarrer dessus. C'est le sens du contrat.

---

*Ce contrat est la source de vérité du relais Sourcing → Big Data. Toute évolution du format se répercute ici, et nulle part ailleurs.*
