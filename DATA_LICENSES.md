# Licences & attributions des données

Ce dépôt redistribue de **petits échantillons de démonstration** de jeux de données
publics, à des fins **pédagogiques** (MSc Data Management, aivancity). Chaque
échantillon (`examples/<source>/sample_output/`) **conserve les conditions de sa
source** — listées ci-dessous. Le **code** du dépôt (`src/`, scripts d'ingestion)
est fourni à des fins éducatives et **ne couvre pas** les données : les échantillons
restent soumis aux licences de leurs sources.

Deux sources exigent une **citation** (MovieLens, Amazon) : elle est reproduite ici.

---

## Par source

| Sujet | Source | Conditions | Échantillon redistribué ici |
|---|---|---|---|
| **A** NYC taxis | NYC TLC / NYC Open Data | Données publiques, usage libre, attribution simple | Tranche réelle (~5 000 lignes) |
| **B** OpenAQ | OpenAQ | Licence **par fournisseur** (attribution) — voir known_issues | **Aucune donnée réelle** : échantillon **synthétique** généré par nous |
| **C** Hacker News | HN Firebase API | API sous **MIT** ; contenu public | Tranche réelle (flux récent) |
| **D** GH Archive | GH Archive (événements GitHub publics) | Usage libre | Tranche réelle (5 000 événements) |
| **E** GDELT 2.0 | The GDELT Project | Libre d'usage **avec attribution** (« The GDELT Project ») | Tranche réelle (~1 400 événements) |
| **Alt.1** MovieLens | GroupLens (Univ. of Minnesota) | Redistribution **autorisée sous les mêmes conditions** ; **usage non commercial** ; **citation obligatoire** | Tranche réelle (ml-latest-small) |
| **Alt.2** Amazon Reviews 2023 | McAuley Lab (UCSD) | **Packaging MIT** ; **texte des avis** régi par les **Amazon Customer Reviews Terms of Use** ; **citation obligatoire** | Tranche réelle (~2 000 avis, catégorie All_Beauty) |

> ⚠️ **Correction :** une version antérieure de la documentation indiquait « CC BY-SA »
> pour Amazon Reviews — **c'est erroné**. La condition réelle est : packaging MIT +
> Amazon Customer Reviews Terms of Use pour le texte.

---

## Citations obligatoires

**MovieLens (Alt.1).**
> F. Maxwell Harper and Joseph A. Konstan. 2015. *The MovieLens Datasets: History
> and Context.* ACM Transactions on Interactive Intelligent Systems (TiiS) 5, 4,
> Article 19. https://doi.org/10.1145/2827872

Usage **non commercial** uniquement (permission requise pour tout usage commercial,
auprès de GroupLens, Univ. of Minnesota). Toute redistribution conserve ces conditions.

**Amazon Reviews 2023 (Alt.2).**
> Yupeng Hou, Jiacheng Li, Zhankui He, An Yan, Xiusi Chen, and Julian McAuley. 2024.
> *Bridging Language and Items for Retrieval and Recommendation.* arXiv:2403.03952.

Le **texte des avis** reste soumis aux **Amazon Customer Reviews Terms of Use** :
toute redistribution suppose d'accepter la politique d'Amazon. Ne pas en faire un
usage contraire à ces conditions (notamment pour un produit public en M4).

---

## Sources vérifiées

- MovieLens — conditions d'usage : <https://files.grouplens.org/datasets/movielens/ml-latest-small-README.html>
- Amazon Reviews 2023 : <https://amazon-reviews-2023.github.io/> · <https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023>
- GDELT : <https://www.gdeltproject.org/> · OpenAQ : <https://openaq.org/> · GH Archive : <https://www.gharchive.org/>

*Les échantillons sont volontairement minimes (quelques milliers de lignes) et
destinés à illustrer le pipeline, non à se substituer aux jeux complets.*
