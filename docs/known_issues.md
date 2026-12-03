## Les six points essentiels

### 1. GDELT mesure la couverture médiatique, pas la réalité


Un événement n'apparaît dans GDELT que si la presse en parle. Les indicateurs
comme `NumMentions` (nombre de mentions) ou `AvgTone` (ton moyen des articles)
décrivent donc l'attention des médias, et non l'importance réelle d'un
événement. C'est aussi le cas de `NumSources` et `NumArticles`, présentes dans
la source mais non conservées dans notre sortie (voir le dictionnaire de
données, section 4).
Les grands sujets d'actualité créent des pics artificiels ;
Les régions peu médiatisées sont presque invisibles.

### 2. Les fichiers bruts n'ont pas d'en-tête de colonnes

Chaque fichier contient 61 colonnes séparées par des tabulations, mais aucun nom
de colonne. Pour les lire, il faut s'appuyer sur la documentation officielle de
GDELT .

Nous avons donc écrit la liste des 61 noms dans le code (`GDELT_COLUMNS`). Un
simple décalage d'une colonne fausserait toutes les données sans erreur
visible, le code vérifie donc qu'il y a exactement 61 colonnes.

### 3. Deux dates différentes coexistent

- `SQLDATE` : date à laquelle l'événement s'est produit.
- `DATEADDED` : date à laquelle GDELT l'a ajouté à sa base.

Un article publié aujourd'hui peut évoquer un événement ancien. Ainsi, alors que
nous avons collecté les données du 16 au 19 octobre 2026, les `SQLDATE` vont du
18 octobre 2016 au 19 octobre 2026.

Nous avons rangé les fichiers par `DATEADDED` (un dossier par jour de collecte),
ce qui garde un classement simple. 


### 4. Le pays des acteurs est souvent absent

Colonne   
`Actor1CountryCode` (pays du 1er acteur) 
`Actor2CountryCode` (pays du 2e acteur) 
`ActionGeo_*` (lieu de l'action) 

Un code vide signifie que l'acteur n'est rattaché à aucun pays (une entreprise,
un groupe…). Il ne veut pas dire « le monde entier ».


### 5. Les pays sont codés selon deux normes différentes

- Les acteurs utilisent des codes à 3 lettres (norme CAMEO) : `USA`, `RUS`.
- Le lieu de l'action utilise des codes à 2 lettres (norme FIPS) : `US`, `RS`.

Les deux ne se correspondent pas toujours de façon évidente : la Russie est
`RUS` d'un côté et `RS` de l'autre.


### 6. Le téléchargement est lent, et l'historique complet coûte cher

Le serveur public de GDELT n'autorise qu'une requête toutes les 5 secondes. Notre
code respecte cette limite, soit environ 8 minutes de téléchargement par jour de
données (96 lots).

Pour récupérer tout l'historique (depuis février 2015), il faut passer par
Google BigQuery (`gdelt-bq.gdeltv2`). La table pèse plusieurs téraoctets, et
BigQuery facture selon le volume lu.


À noter : l'API « DOC » de GDELT ne remonte qu'environ 3 mois en arrière.

---

## Ce que nous avons observé dans nos données


### Des catégories très déséquilibrées

La colonne `QuadClass` classe chaque événement en 4 grandes familles. La
coopération verbale (catégorie 1) représente 61,7 % des lignes, contre seulement
13,5 % pour les conflits matériels (catégorie 4).

Un modèle entraîné tel quel aurait tendance à ignorer les catégories rares : il
faudra rééquilibrer les données ou choisir des métriques adaptées.

### Un volume qui varie selon le jour

| Jour | Événements |
|---|---|
| Vendredi 16/10 | 117 540 |
| Samedi 17/10 | 71 409 |
| Dimanche 18/10 | 64 476 |
| Lundi 19/10 | 112 282 |

Le week-end compte environ 40 % d'événements en moins, car la presse publie
moins. Il ne faut donc pas extrapoler un volume annuel à partir d'un seul jour,
et il faut tenir compte du jour de la semaine avant de comparer deux périodes.

### Un même article produit plusieurs événements

La colonne `SOURCEURL` (adresse de l'article) ne contient que 68 876 adresses
différentes pour 365 707 événements : 81 % des valeurs sont des répétitions. Les
URL ne doivent donc pas être comptées comme autant d'articles indépendants.

### Le code d'événement peut perdre ses zéros

`EventCode` peut commencer par 0 (par exemple `010`). Il est bien enregistré
comme texte dans nos fichiers Parquet, mais si on relit le CSV sans précaution,
`010` devient `10`.


---

## Comment fonctionne notre collecte

La période collectée est fixée dans`config/sources.yml`. Relancer le script produit exactement les mêmes données, y compris le même échantillon aléatoire (`random_state=42`). Seules la date
d'extraction et la version du code changent dans `MANIFEST.json`.

Chaque jour est rangé dans son propre dossier, supprimé puis recréé à chaque exécution. Pour la même raison, nous ne collectons que des journées complètes : une journée partielle remplacerait une version plus complète.

Un lot introuvable ou illisible (fichier absent après 5 tentatives, archive corrompue, CSV mal formé) est signalé puis ignoré, sans interrompre la collecte, et le nombre de lots manquants est noté dans `MANIFEST.json`. Une mise en veille de l'ordinateur pendant l'exécution provoque ce type de trou (constaté lors d'un test fin novembre) : mieux vaut le garder allumé jusqu'à la fin.

Chaque lot est lu avec une limite de lignes (`limit`, 5 000 par défaut). Sur notre collecte, le plus gros lot compte 2 540 lignes, la limite n'a donc jamais été atteinte. Si elle l'était, le lot serait signalé comme tronqué dans la console et dans `MANIFEST.json`.

Les fichiers téléchargés sont conservés dans un cache local (`data/cache/gdelt/`, non versionné). Si le run échoue après le téléchargement, une relance réutilise ces fichiers au lieu de tout retélécharger. Les données restent en revanche gardées en mémoire puis écrites en une seule fois : c'est adapté à quelques jours, mais pour plusieurs semaines il faudrait écrire les fichiers jour par jour.

Avec l'option `--offline`, le script génère un petit jeu de données fictives ayant la même structure que les vraies, pour tester la suite du projet. Elles sont écrites à part, dans `data/synthetic/` (avec leur propre `MANIFEST.json`, marqué « ⚠ ÉCHANTILLON SYNTHÉTIQUE »), et ne peuvent donc jamais se mélanger aux vraies données. Si GDELT est injoignable sans cette option, le script s'arrête avec un message d'erreur plutôt que de produire des données fictives.

Le fichier `lastupdate.txt` de GDELT annonce parfois un lot quelques minutes avant qu'il soit en ligne. Notre fonction `resolve_export_url` gère ce cas en reprenant le lot précédent. Elle reste disponible pour récupérer les derniers lots.

Les données GDELT sont libres d'utilisation, à condition de citer la source : « The GDELT Project ».

---

## Ce que contient le dépôt aujourd'hui

- `data/raw/gdelt/` : une vraie collecte du 16 au 19 octobre 2026, soit 384 lots
  sur 384 (aucun manquant) et 365 707 événements, répartis dans 14 fichiers
  Parquet (environ 11,4 Mo au total). Le détail est dans `MANIFEST.json`.
- `data/sample/` : un échantillon de 1 000 lignes tirées au hasard sur les
  4 jours (`gdelt_sample.parquet` et `gdelt_sample.csv`), pour explorer les
  données rapidement.

---

## Petit lexique

- **Lot** : fichier publié par GDELT toutes les 15 minutes (96 par jour).
- **Parquet** : format de fichier compact et rapide à lire, très utilisé pour
  les données.
- **Partition** : sous-dossier regroupant les données d'un même jour
  (`year=…/month=…/day=…`), pour ne lire que la période utile.
- **MANIFEST** : fichier `MANIFEST.json` qui décrit la collecte (source,
  période, nombre de fichiers, anomalies…).
- **CAMEO** : système de codes des acteurs et des types d'événements utilisé
  par GDELT.
- **FIPS** : norme américaine de codes pays à 2 lettres.
