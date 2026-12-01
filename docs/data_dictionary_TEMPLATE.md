# Dictionnaire de données — `<source>`  *(gabarit à remplir)*

> Une ligne par champ de la sortie `data/raw/<source>/`. À livrer à la fin de M1.
> Rappel : c'est ce document (avec le `MANIFEST.json`) qui doit suffire à M2 pour travailler **sans lire le code d'ingestion**.

**Source :** `<nom>` · **Code sujet :** `<A–E / Alt>` · **Format :** Parquet · **Partition :** `<year/month | country/date | …>`

| Champ | Type | Unité | Nullable | Exemple | Description | Particularité / piège source |
|---|---|---|---|---|---|---|
| `<champ_1>` | `<int / float / string / timestamp / bool>` | `<unité ou —>` | `<oui/non>` | `<valeur>` | `<à quoi ça sert>` | `<fuseau, encodage, valeur sentinelle…>` |
| `<champ_2>` |  |  |  |  |  |  |
| `<champ_3>` |  |  |  |  |  |  |

## Notes de volumétrie
- Nombre de lignes ingérées : `<n>`
- Période couverte : `<du … au …>`
- Taille sur disque : `<Mo/Go>`
- Volume **cible** (échelle visée en M2) : `<…>`

## Conventions
- Tous les horodatages sont en **UTC**.
- Valeurs manquantes = `null` (jamais `0`, `-1` ou `""` comme sentinelle sans le documenter ici).
