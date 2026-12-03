# Licences et attribution des données

Ce dépôt redistribue un **petit échantillon** de données GDELT à des fins
**pédagogiques** (MSc Data Management, aivancity). Le code du dépôt (`src/`,
`ingestion/`, `tests/`) est fourni à des fins éducatives et ne couvre pas les
données, qui restent soumises aux conditions de leur source.

## GDELT 2.0 Event Database (sujet E)

| | |
|---|---|
| Producteur | The GDELT Project |
| Conditions | Libre d'usage, y compris commercial, **avec attribution** |
| Attribution à reproduire | « The GDELT Project » |
| Données redistribuées ici | `data/sample/gdelt_sample.parquet` et `.csv` : 1 000 événements réels tirés au hasard sur la collecte du 16 au 19 octobre 2026 |
| Données non redistribuées | Le lot complet (`data/raw/gdelt/`, 365 707 événements) n'est pas versionné ; il se régénère avec le pipeline (voir README) |

Les données produites par le mode `--offline` (`data/synthetic/`) sont
**fabriquées** par notre script. Ce ne sont pas des données GDELT, et elles ne
sont pas versionnées.

## Source

- The GDELT Project : <https://www.gdeltproject.org/>
- Conditions d'utilisation : <https://www.gdeltproject.org/about.html#termsofuse>
