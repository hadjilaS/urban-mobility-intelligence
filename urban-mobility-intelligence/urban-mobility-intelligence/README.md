# Urban Mobility Intelligence — Analyse des flux de taxis
## Projet Big Data avec PySpark | Master 2 Informatique

**Question centrale :** quelles zones génèrent les principaux flux de déplacements, et comment la demande, la durée et les revenus varient-ils selon le temps et l'espace ?

**Livrables :** notebook `notebooks/Urban_Mobility_Intelligence.ipynb` (Tasks 1 à 9, exécuté de haut en bas), ce rapport, et le dossier `output/` (figures, tableaux de résultats en CSV, plans d'exécution, captures du Spark UI).

---

## Membres du groupe

| Nom | Identifiant étudiant | GitHub |
|---|---|---|
| SETBEL Hadjila | *à compléter* | *à compléter* |
| MAHFOUDH Doua | *à compléter* | *à compléter* |
| MSILI Yasmine | *à compléter* | *à compléter* |

## Reproduire le projet

| Élément | Version utilisée |
|---|---|
| Système | Windows 10 (AMD64), 4 cœurs logiques, 15,8 Go de RAM |
| Java | OpenJDK 17.0.21 (Temurin) |
| Python | 3.11.9 (environnement virtuel `venv`) |
| Spark / PySpark | 3.5.10 |
| Bibliothèques | pandas < 3, pyarrow, matplotlib, jupyterlab |
| Windows uniquement | `winutils.exe` et `hadoop.dll` (Hadoop 3.3.6) dans `C:\hadoop\bin` |

```bat
:: 1. Environnement
python -m venv venv
venv\Scripts\python -m pip install "pyspark==3.5.*" pyarrow jupyterlab "pandas<3" matplotlib

:: 2. Données (dans data\raw, jamais versionnées dans Git)
curl -L -O https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-08.parquet
curl -L -O https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-09.parquet
curl -L -O https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-10.parquet
curl -L -O https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv

:: 3. Exécution : ouvrir le notebook puis Kernel > Restart Kernel and Run All Cells
venv\Scripts\python -m jupyterlab
```

```
urban-mobility-intelligence/
├── README.md                     ← ce rapport
├── .gitignore                    ← exclut data/ et les fichiers volumineux
├── notebooks/Urban_Mobility_Intelligence.ipynb
├── data/raw/                     ← données téléchargées (hors Git)
├── data/processed/               ← données nettoyées et copies de test (hors Git)
└── output/
    ├── figures/                  ← 8 graphiques PNG
    ├── logs/                     ← tableaux de résultats (CSV) et plans d'exécution
    └── screenshots/              ← captures du Spark UI
```

---

## 1. Résumé exécutif

Nous avons analysé **10 972 731 trajets de taxis jaunes new-yorkais** (août à octobre 2026, après nettoyage de 11 578 854 trajets bruts), représentant **346,1 millions de dollars** de revenus. La demande est **massivement concentrée à Manhattan** : 87,3 % des départs, dont 91,1 % restent dans Manhattan. Les flux dominants sont des trajets **courts entre quartiers résidentiels voisins**, le premier étant Upper East Side South → Upper East Side North (68 313 trajets, environ 1 mile). **Les zones les plus fréquentées ne sont pas les plus rentables par trajet** : JFK et LaGuardia ne représentent que 6,7 % des départs mais **16,3 % des revenus**. Le temps structure fortement la demande : forte montée le matin (+109 % entre 5 h et 6 h en semaine), pic en fin d'après-midi et en soirée, demande nocturne bien plus forte le week-end, et une **vitesse moyenne divisée par deux** entre la nuit (17,0 mph) et la journée de semaine (8,7 mph). Le volume quotidien a fortement augmenté sur la période (moyenne mobile de 92 835 à 135 959 trajets par jour). L'analyse des flux montre que **80 % des trajets restent dans Manhattan** et que **677 couples de zones (1,5 % des couples observés) concentrent la moitié des trajets** ; aux heures de pointe, la demande augmente de 45 % par heure tandis que la vitesse baisse de 15,5 %. Côté performances, le format **Parquet est 14,7 fois plus rapide que le CSV** et la **Broadcast Join 3 fois plus rapide** qu'une jointure classique.

## 2. Description des données

| Élément | Valeur |
|---|---|
| Source / URL | NYC Taxi and Limousine Commission (TLC) — Trip Record Data : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page |
| Date de téléchargement | 19/12/2026 (11 h 51 – 11 h 53) |
| Période couverte | 1er août 2026 – 31 octobre 2026 (3 mois consécutifs, 92 jours) |
| Fichiers utilisés | `yellow_tripdata_2026-08.parquet` (59 043 961 octets), `yellow_tripdata_2026-09.parquet` (67 374 896 octets), `yellow_tripdata_2026-10.parquet` (75 037 842 octets), `taxi_zone_lookup.csv` (12 331 octets) |
| Format source | Parquet (trajets), CSV (référentiel des 265 zones) |
| Taille totale sur disque | 201 469 030 octets (≈ 201 Mo) |
| Nombre de lignes avant nettoyage | 11 578 854 (août : 3 336 716 ; septembre : 3 876 044 ; octobre : 4 366 094) |
| Nombre de lignes après nettoyage | 10 972 731 (94,77 %) |
| Principales colonnes | horodatages de départ et d'arrivée, `PULocationID` / `DOLocationID` (zones de départ et d'arrivée), `trip_distance` (miles), `payment_type`, `RatecodeID`, `fare_amount`, `tip_amount`, `tolls_amount`, `total_amount` ($), `cbd_congestion_fee`, `request_source` (21 colonnes au total) |

Les trois fichiers mensuels ont exactement le même schéma (21 colonnes, mêmes types). Les fichiers 2026 contiennent une colonne `request_source` absente du dictionnaire de données habituel : elle a été conservée et explorée (section 4).

## 3. Task 1 — Qualité des données

| Contrôle | Résultat |
|---|---|
| Lignes avant nettoyage | 11 578 854 |
| Lignes après nettoyage | 10 972 731 (5,23 % retirés) |
| Doublons détectés | **7 doublons exacts** (toutes colonnes identiques), supprimés. **369 274 doublons sur la clé métier** (fournisseur + horodatages + zones), toujours par paires : signalés et conservés (voir ci-dessous) |
| Valeurs nulles principales | `request_source` : 70,33 %. `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `airport_fee`, `congestion_surcharge` : 29,68 % chacune, **sur les mêmes 3 436 324 trajets**, qui sont **tous** des trajets `payment_type = 0` (Flex Fare). Aucune valeur nulle sur les horodatages, les zones, les distances et les montants |
| Valeurs incohérentes détectées | 47 départs hors période (3 en janvier 2009, 14 fin juillet, 30 début novembre) ; durées de −300 518 à 9 855 min ; distances jusqu'à 234 597 miles ; vitesses jusqu'à 3,9 millions de mph ; montants jusqu'à −1 866,89 $ et 10 003,70 $ |
| Règles de nettoyage appliquées | 10 règles (R0 à R9), détaillées ci-dessous |

**Impact de chaque règle** (`motif retenu` = première règle violée, sans double comptage ; dénominateur : 11 578 847 lignes après suppression des doublons exacts) :

| Règle | Condition d'exclusion | Lignes concernées | Motif retenu | % |
|---|---|---:|---:|---:|
| R0 | horodatage, distance ou montant manquant | 0 | 0 | 0,000 |
| R1 | départ hors de la période | 47 | 47 | 0,000 |
| R2 | durée ≤ 0 | 145 188 | 145 187 | 1,254 |
| R3 | durée > 6 h | 1 991 | 1 984 | 0,017 |
| R4 | distance ≤ 0 | 420 075 | 414 638 | 3,581 |
| R5 | distance > 100 miles | 433 | 431 | 0,004 |
| R6 | vitesse moyenne > 80 mph | 3 497 | 3 325 | 0,029 |
| R7 | `fare_amount` ou `total_amount` < 0 | 45 670 | 40 504 | 0,350 |
| R8 | `total_amount` > 1 000 $ | 21 | 0 | 0,000 |
| R9 | zone absente ou hors de 1–265 | 0 | 0 | 0,000 |
| **Total** | | | **606 116** | **5,23** |

**Choix de nettoyage.** Les règles n'excluent que des valeurs **impossibles ou manifestement erronées**. Les seuils ont été choisis à partir des quantiles : le 99e centile vaut 66 min pour la durée, 19,4 miles pour la distance, 34 mph pour la vitesse et 106,65 $ pour le montant total. Les seuils retenus (6 h, 100 miles, 80 mph, 1 000 $) sont donc très au-delà du comportement normal. Ensemble, R3, R5, R6 et R8 n'excluent que 0,05 % des trajets : **les conclusions ne dépendent pratiquement pas de ces choix**. Les 21 trajets à plus de 1 000 $ violaient tous déjà une autre règle.

**Informations perdues.** Les deux règles principales retirent les trajets de **distance nulle** (3,58 %) et de **durée nulle ou négative** (1,25 %) : courses annulées, taximètres mal utilisés ou distances non enregistrées. La règle R7 retire les **annulations et remboursements** (montants négatifs), qui seraient utiles pour étudier les litiges mais pas les flux.

**Doublons sur la clé métier.** Les exemples examinés montrent deux situations : (1) un trajet et sa ligne d'**annulation** (mêmes valeurs, montants opposés, paiement « litige » ou « gratuit »), dont la ligne négative est retirée par R7 ; (2) un **même trajet enregistré deux fois**, une fois en Flex Fare (`payment_type = 0`) et une fois payé par carte (`payment_type = 1`), avec des montants presque identiques. Le second cas peut **surestimer les volumes, jusqu'à environ 3 %**. Ces lignes ont été conservées faute de règle fiable pour choisir la bonne ligne ; c'est une limite documentée (section 12) et une piste d'amélioration.

**Valeurs nulles.** Les 29,68 % de valeurs nulles ne sont pas des erreurs : elles correspondent exactement aux trajets **Flex Fare** (`payment_type = 0`), pour lesquels ces champs ne sont pas renseignés. Ces trajets ont été conservés, car leurs zones, horodatages, distances et montants sont complets.

## 4. Task 2 — Filtrage et exploration

Cinq filtres répondant à des questions métier, calculés en un seul passage et comparés à la référence :

| Filtre | Conditions | Trajets | Part | Distance moy. | Durée moy. | Vitesse moy. | Montant moy. |
|---|---|---:|---:|---:|---:|---:|---:|
| F1 nuits du week-end | ven. ≥ 22 h, sam. < 5 h ou ≥ 22 h, dim. < 5 h | 1 077 012 | 9,82 % | 3,96 mi | 17,4 min | 12,6 mph | 31,42 $ |
| F2 aéroports | départ ou arrivée à JFK, LaGuardia ou Newark | 938 273 | 8,55 % | 12,95 mi | 39,3 min | 21,9 mph | 78,52 $ |
| F3 congestion en heure de pointe | semaine, 7–9 h ou 16–19 h, < 3 miles, > 30 min | 48 356 | 0,44 % | 1,63 mi | 37,3 min | 2,8 mph | 45,47 $ |
| F4 week-end de Labor Day | du 5 au 7 septembre 2026 | 295 582 | 2,69 % | 4,41 mi | 17,1 min | 13,8 mph | 32,44 $ |
| F5 pourboires généreux | carte, tarif ≥ 10 $, pourboire > 25 % | 2 535 301 | 23,11 % | 3,02 mi | 17,6 min | 9,6 mph | 31,64 $ |
| Référence | tous les trajets nettoyés | 10 972 731 | 100 % | 3,67 mi | 18,4 min | 10,9 mph | 31,54 $ |

- **Aéroports (F2)** : 8,6 % des trajets mais des courses 3,5 fois plus longues et 2,5 fois plus chères. Premier flux au départ d'un aéroport : JFK → Times Square/Theatre District (20 143 trajets, 96,95 $ en moyenne, 62,5 min).
- **Congestion (F3)** : 48 356 trajets courts roulent en moyenne à **2,8 mph**, presque à l'allure d'un piéton. Les 10 premières zones de départ concernées sont toutes à Manhattan : Upper East Side South (2 405), Midtown Center (2 301), Upper East Side North (1 980)…
- **Labor Day (F4)** : par rapport à la moyenne des mêmes jours de la semaine, la demande baisse de **23,2 % le samedi**, de 13,3 % le dimanche et de 9,2 % le lundi férié.
- **Comparaison des mois** : la part des trajets d'aéroport diminue (9,20 % → 8,48 % → 8,12 %) pendant que la congestion augmente (0,23 % → 0,59 % → 0,47 % des trajets), ce qui est cohérent avec la reprise de l'activité après l'été.
- **Colonne `request_source`** (nouvelle en 2026) : vide pour 71,5 % des trajets ; `HV0003` pour 17,4 % et `HV0005` pour 8,8 %. Dans la nomenclature TLC des licences de VTC à fort volume, HV0003 désigne Uber et HV0005 Lyft : environ un quart des courses de taxis jaunes semble donc avoir été commandé via ces applications.

**Les 20 cas les plus extrêmes** (indicateur : `total_amount`, car les revenus sont au cœur de la question centrale ; extrait) :

| Départ | Arrivée | Distance | Durée | RatecodeID | Paiement | Total |
|---|---|---:|---:|---:|---:|---:|
| Corona | Williamsburg (South Side) | 0,21 mi | 0,7 min | 5 (négocié) | espèces | 991,00 $ |
| Red Hook | Bloomfield/Emerson Hill | 15,26 mi | 21,1 min | 5 (négocié) | espèces | 965,92 $ |
| Midtown North | Midtown North | 0,01 mi | 0,1 min | 5 (négocié) | espèces | 804,25 $ |
| JFK Airport | Outside of NYC | 97,84 mi | 130,3 min | 4 (Nassau/Westchester) | espèces | 694,71 $ |
| Times Sq/Theatre District | Outside of NYC | 91,13 mi | 103,8 min | 4 (Nassau/Westchester) | espèces | 671,83 $ |

Ces cas se répartissent en deux groupes. Les **trajets longs hors de la ville** (RatecodeID 4, 90 à 98 miles, plus de 100 minutes, péages) sont **plausibles**. En revanche, les montants de 700 à 990 $ pour moins d'un mile en quelques secondes, en **tarif négocié payé en espèces**, sont très probablement des **erreurs de saisie** : une règle sur le prix par mile permettrait de les écarter.

**Valeurs atypiques (méthode de Tukey : au-delà de Q3 + 1,5 × IQR)** :

| Variable | Q1 | Q3 | Borne haute | Atypiques | Part | Dont trajets d'aéroport |
|---|---:|---:|---:|---:|---:|---:|
| Distance (miles) | 1,15 | 4,34 | 9,12 | 1 051 952 | 9,59 % | 64,9 % |
| Durée (min) | 9,32 | 23,65 | 45,15 | 488 565 | 4,45 % | 66,6 % |
| Montant total ($) | 18,06 | 36,23 | 63,48 | 943 342 | 8,60 % | 72,6 % |

Les trajets d'aéroport représentent 8,6 % de l'ensemble mais **65 à 73 % des valeurs atypiques** : un cas atypique au sens statistique correspond le plus souvent à un **type de trajet légitime**, pas à une erreur.

## 5. Task 3 — Agrégations

**Indicateurs globaux** : 10 972 731 trajets, 346 122 400 $ de revenu total, montant moyen 31,54 $ (médiane 24,78 $), distance moyenne 3,67 miles (médiane 2,07), durée moyenne 18,4 min (médiane 15,3). Les moyennes nettement supérieures aux médianes traduisent des distributions étirées vers le haut par les trajets longs.

**Par type de paiement** (dénominateurs : `part` = trajets du type / tous les trajets ; `% avec pourboire` = trajets avec pourboire / trajets du type ; `taux de pourboire` = Σ pourboires / Σ tarifs du type) :

| Paiement | Trajets | Part | Montant moyen | Montant médian | % avec pourboire | Taux de pourboire |
|---|---:|---:|---:|---:|---:|---:|
| Carte bancaire | 6 849 680 | 62,42 % | 30,59 $ | 22,74 $ | 91,1 % | 22,1 % |
| Flex Fare | 3 129 754 | 28,52 % | 35,06 $ | 31,58 $ | 6,2 % | 1,1 % |
| Espèces | 940 751 | 8,57 % | 26,96 $ | 18,95 $ | 0,0 % | 0,0 % |
| Litige | 33 936 | 0,31 % | 29,68 $ | 18,65 $ | 0,0 % | 0,0 % |
| Gratuit | 18 608 | 0,17 % | 24,79 $ | 16,85 $ | 0,0 % | 0,0 % |

Le taux nul pour les espèces est un **biais de mesure** : la TLC n'enregistre que les pourboires payés par carte.

**Par zone de départ** (seuil minimal : 1 000 trajets ; 164 zones sur 262 retenues, couvrant 99,7 % des trajets) :

| Zone de départ | Trajets | Part des trajets | Part du revenu | Montant moyen | Durée médiane |
|---|---:|---:|---:|---:|---:|
| Upper East Side South | 482 057 | 4,39 % | 3,16 % | 22,69 $ | 10,5 min |
| JFK Airport | 439 207 | 4,00 % | **10,23 %** | 80,63 $ | 43,2 min |
| Midtown Center | 433 939 | 3,95 % | 3,53 % | 28,18 $ | 14,2 min |
| Upper East Side North | 419 791 | 3,83 % | 2,85 % | 23,47 $ | 11,2 min |
| Penn Station/Madison Sq West | 342 961 | 3,13 % | 2,77 % | 27,96 $ | 15,9 min |
| LaGuardia Airport | 295 691 | 2,69 % | **6,09 %** | 71,25 $ | 31,3 min |

**Question métier — les zones les plus fréquentées génèrent-elles le plus de revenus ?** Oui en **revenu total** : 9 des 10 zones les plus fréquentées figurent aussi dans le top 10 des revenus, et la corrélation de rang entre nombre de trajets et revenu est de **0,99**. Non en **revenu par trajet** : la corrélation de rang entre volume et montant moyen est **négative (−0,71)**. Les zones résidentielles de Manhattan (Upper East Side, Upper West Side) cumulent beaucoup de courses courtes et bon marché, tandis que les aéroports rapportent 2,3 à 2,6 fois leur poids en nombre de trajets. Les 10 zones les plus fréquentées concentrent 33,4 % des trajets et 38,6 % du revenu.

**Tranche horaire × type de jour** (débit = trajets / (heures de la tranche × jours du type) ; 65 jours de semaine et 27 jours de week-end) :

| Tranche | Trajets/heure (semaine) | Trajets/heure (week-end) | Vitesse moy. (semaine) | Vitesse moy. (week-end) | Durée moy. (semaine) |
|---|---:|---:|---:|---:|---:|
| Nuit (0–6 h) | 1 381 | 3 678 | 17,0 mph | 14,2 mph | 16,7 min |
| Pointe matin (7–9 h) | 5 146 | 2 703 | 10,4 mph | 15,5 mph | 18,3 min |
| Journée (10–15 h) | 5 839 | 6 059 | 8,7 mph | 11,0 mph | 20,4 min |
| Pointe soir (16–19 h) | 7 046 | 7 387 | 8,7 mph | 10,2 mph | 18,6 min |
| Soirée (20–23 h) | 7 111 | 6 382 | 12,0 mph | 12,1 mph | 17,4 min |

**Par mois :**

| Mois | Trajets | Trajets/jour | Revenu | Montant moyen | % aéroport | % frais CBD | Taux de pourboire (carte) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Août 2026 | 3 163 043 | 102 034 | 95,4 M$ | 30,15 $ | 9,20 % | 77,1 % | 22,0 % |
| Septembre 2026 | 3 666 697 | 122 223 | 118,0 M$ | 32,18 $ | 8,48 % | 75,8 % | 22,1 % |
| Octobre 2026 | 4 142 991 | 133 645 | 132,8 M$ | 32,05 $ | 8,12 % | 75,7 % | 22,2 % |

**Interprétation.** La demande quotidienne progresse de 31 % entre août et octobre (fin des vacances d'été), alors que le comportement des clients reste stable (taux de pourboire de 22 % chaque mois). Environ trois trajets sur quatre paient le péage urbain de Manhattan (`cbd_congestion_fee`), ce qui confirme le poids du centre-ville.

## 6. Task 4 — Jointures

| Jointure | Type | Lignes en entrée | Lignes en sortie | Non-appariées |
|---|---|---:|---:|---:|
| trajets ⋈ zones (départ) | inner | 10 972 731 | 10 972 731 | 0 |
| trajets ⟕ zones (départ puis arrivée) | left | 10 972 731 | 10 972 731 | 0 |
| trajets ▷ zones (départ) | left_anti | 10 972 731 | 0 | 0 |
| trajets ▷ zones (arrivée) | left_anti | 10 972 731 | 0 | 0 |
| zones ⋉ trajets (départs) | left_semi | 265 | 262 | 3 |
| zones ▷ trajets (départs) | left_anti | 265 | 3 | 3 |

**Clés et cardinalités.** La table des trajets (table de faits) référence deux fois le référentiel des zones (table de dimension) : `PULocationID` et `DOLocationID` → `LocationID`. Le référentiel compte 265 lignes et 265 identifiants distincts : la relation est donc **plusieurs-à-un (N:1)** et une jointure ne peut pas multiplier les trajets, ce que confirme le nombre de lignes inchangé après la jointure `left`.

**Contrôles.** Les 263 identifiants utilisés dans les trajets existent tous dans le référentiel (aucun trajet non apparié). Trois zones n'ont aucun départ : Governor's Island/Ellis Island/Liberty Island (deux identifiants) et Great Kills Park. Deux entrées du référentiel ne désignent pas un quartier réel (264 « Unknown » et 265 « Outside of NYC ») : 0,64 % des trajets ont au moins une extrémité de ce type. Ils sont conservés pour les revenus, mais exclus de l'analyse des flux (Task 9).

**Enrichissement.** Manhattan concentre **87,3 % des départs**, et 91,1 % de ces trajets restent dans Manhattan. Queens (8,9 % des départs, essentiellement les aéroports) a les trajets les plus longs (11,4 miles en moyenne).

**Broadcast.** Le référentiel est minuscule (quelques Ko) face à près de 11 millions de trajets : Spark choisit automatiquement une **BroadcastHashJoin** (seuil `autoBroadcastJoinThreshold` de 10 Mo). La petite table est copiée sur chaque exécuteur et la grande table n'est pas redistribuée. La comparaison chronométrée est en section 10.

## 7. Task 5 — Spark SQL

Les DataFrames sont exposés en vues temporaires (`trips`, `zones`). Les trois requêtes utilisent `GROUP BY`, `HAVING` et des CTE (`WITH`) ou des sous-requêtes ; leur code complet est dans le notebook et leurs résultats dans `output/logs/task5_*.csv`.

**Requête 1 — flux origine-destination les plus fréquents** (CTE `flux`, `HAVING COUNT(*) >= 1000`, sous-requête scalaire pour le total) :

| Départ → arrivée | Trajets | Part | Durée moy. | Distance moy. | Montant moy. |
|---|---:|---:|---:|---:|---:|
| Upper East Side South → Upper East Side North | 68 313 | 0,623 % | 7,5 min | 1,02 mi | 16,01 $ |
| Upper East Side North → Upper East Side South | 57 629 | 0,525 % | 9,3 min | 1,00 mi | 17,30 $ |
| Upper East Side South → Upper East Side South | 44 833 | 0,409 % | 6,0 min | 0,62 mi | 14,52 $ |
| Upper East Side North → Upper East Side North | 39 998 | 0,365 % | 4,9 min | 0,61 mi | 13,46 $ |
| Midtown Center → Upper East Side South | 29 659 | 0,270 % | 10,5 min | 1,04 mi | 19,15 $ |

Les 14 premiers flux sont des trajets **internes à Manhattan, de 0,6 à 1,9 mile**. Le premier flux de longue distance est JFK → Times Square (15e, 20 143 trajets, 96,95 $).

**Requête 2 — zones aux plus forts revenus** (CTE `par_zone` et `totaux` ; `indice_valeur` = part du revenu / part des trajets) : JFK (10,23 % du revenu pour 4,00 % des trajets, indice **2,56**) et LaGuardia (6,09 % pour 2,69 %, indice **2,26**) sont les seules zones du top 15 avec un indice supérieur à 1. Les zones de Manhattan ont un indice compris entre 0,72 (Upper East Side South) et 1,00 (Times Square).

**Requête 3 — question métier : où les heures de pointe ralentissent-elles le plus les taxis ?** (agrégation conditionnelle `CASE WHEN`, `HAVING` ≥ 500 trajets dans chaque période) : les plus fortes baisses de vitesse concernent **Brooklyn et le Bronx**. En tête : Sunset Park West (−36,2 %, de 17,6 à 11,2 mph), Williamsburg North Side (−35,6 %), Bushwick South et North (−34,2 %). Ces trajets traversent les grands axes et les ponts vers Manhattan, saturés aux heures de pointe.

**Comparaison SQL / DataFrame.** La partie agrégée de la requête 1 a été réécrite avec l'API DataFrame : **2 257 couples dans les deux cas, 0 ligne de différence** (`exceptAll` dans les deux sens). Les deux plans physiques sont identiques (même `HashAggregate` partiel, même `Exchange hashpartitioning` sur 16 partitions, même lecture des seules colonnes utiles) : SQL et DataFrame passent par le même optimiseur Catalyst.

## 8. Task 6 — Visualisations

Granularités : le **jour** pour l'évolution sur la période (92 points, qui montrent le cycle hebdomadaire) et l'**heure** pour le cycle quotidien. Les volumes horaires sont exprimés en **trajets par jour**, et la figure 4 compare des **moyennes de revenus quotidiens**, car les mois ne comptent pas le même nombre de lundis, de samedis, etc.

![Figure 1](output/figures/fig1_trajets_par_jour.png)
![Figure 2](output/figures/fig2_profil_horaire_trajets.png)
![Figure 3](output/figures/fig3_vitesse_duree_par_heure.png)
![Figure 4](output/figures/fig4_revenu_jour_semaine_mois.png)

**Interprétation.** La **figure 1** montre une forte hausse du volume quotidien : la moyenne mobile sur 7 jours passe d'un minimum de 92 835 trajets (27 août) à un maximum de 135 959 (23 octobre). Le saut principal a lieu à la mi-septembre (+23 à +40 % par rapport à la semaine précédente entre le 9 et le 14 septembre), après le creux du week-end de Labor Day. La **figure 2** oppose deux profils : en semaine, la demande s'effondre la nuit puis double entre 5 h et 6 h, monte jusqu'à la fin d'après-midi et culmine en soirée (7 889 trajets par jour à 21 h) ; le week-end, la demande nocturne est 2,7 fois plus forte qu'en semaine (3 678 contre 1 381 trajets par heure). La **figure 3** montre la congestion : en semaine, la vitesse moyenne passe de 17 mph la nuit à moins de 9 mph en journée et à l'heure de pointe du soir. La **figure 4** montre que le revenu quotidien augmente de mois en mois pour tous les jours de la semaine ; le jeudi et le samedi sont les jours les plus rémunérateurs, le lundi le moins rémunérateur.

## 9. Task 7 — Window Functions

| Analyse | Fonction(s) utilisée(s) | Résultat principal |
|---|---|---|
| Classement par groupe | `row_number`, `rank`, `dense_rank` ; `sum` sur la partition ; cumul `unboundedPreceding → currentRow` | Upper East Side South : 1re destination Upper East Side North (14,2 % des départs de la zone ; 29,4 % pour les 3 premières). JFK : destinations très dispersées (4,6 % pour la première, Times Square) |
| Variation entre périodes | `lag`, `lead` (partition : type de jour ; ordre : heure) | Semaine : plus forte hausse à 6 h (+109,3 % par rapport à 5 h), plus forte baisse à 1 h (−47,8 %). Week-end : plus forte hausse à 9 h (+46,9 %) |
| Cumul ou moyenne mobile | `avg` sur `rowsBetween(-6, 0)` ; `sum` cumulée par mois ; `lag(7)` | Moyenne mobile sur 7 jours entre 92 835 (27 août) et 135 959 (23 octobre) trajets par jour |

**Définition des fenêtres.** Une fenêtre est définie par une **partition** (groupes indépendants : la zone de départ, le type de jour), un **ordre** (nombre de trajets décroissant, heure, date) et un **cadre** (les 6 jours précédents et le jour courant pour la moyenne mobile, du début du mois au jour courant pour le cumul). Contrairement à un `groupBy`, qui réduit les 44 604 couples origine-destination à 262 lignes (une par zone), une fenêtre **conserve les 44 604 lignes** et ajoute à chacune une valeur calculée sur son groupe. On peut ainsi classer chaque destination dans sa zone, comparer chaque heure à la précédente ou lisser une série, sans perdre le détail.

## 10. Task 8 — Performance

**Opération mesurée** (représentative de la Task 3) : lecture des trajets nettoyés puis, par zone de départ, nombre de trajets, revenu, distance et durée moyennes ; l'action chronométrée (`toPandas`) force l'exécution complète. **Volume :** 10 972 731 lignes. **Machine :** Windows 10, 4 cœurs logiques, 15,8 Go de RAM, Java 17.0.21, Python 3.11.9, Spark 3.5.10, `spark.driver.memory = 4g`, `spark.sql.shuffle.partitions = 16`. **Protocole :** 3 exécutions par configuration ; chaque résultat est comparé à celui de la première configuration de l'expérience (identique dans les 12 cas) ; l'exécution adaptative (AQE) est désactivée pendant les mesures pour que chaque configuration garde la stratégie annoncée.

| Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) | Écart-type (s) | Gain |
|---|---:|---:|---:|---:|---:|---:|
| E1 · `local[1]` (1 cœur), Parquet | 2,40 | 2,18 | 2,24 | 2,27 | 0,11 | |
| E1 · `local[*]` (4 cœurs), Parquet | 1,75 | 1,66 | 1,35 | **1,59** | 0,21 | ×1,4 |
| E2 · CSV (schéma explicite) | 23,11 | 23,12 | 21,72 | 22,65 | 0,81 | |
| E2 · Parquet | 1,70 | 1,56 | 1,36 | **1,54** | 0,18 | ×14,7 |
| E3 · Sans cache | 1,34 | 1,17 | 1,22 | 1,24 | 0,08 | |
| E3 · Avec cache (après mise en cache) | 1,12 | 0,89 | 0,86 | **0,95** | 0,14 | ×1,3 |
| E4 · 200 partitions de shuffle (partitionnement A) | 3,59 | 3,68 | 3,37 | 3,55 | 0,16 | |
| E4 · 16 partitions de shuffle (partitionnement B) | 1,36 | 1,62 | 1,45 | **1,48** | 0,13 | ×2,4 |
| E5 · Copie non partitionnée (filtre sur octobre) | 1,48 | 1,20 | 1,03 | 1,24 | 0,23 | |
| E5 · Partitionnée par mois (octobre seul) | 0,90 | 0,74 | 0,68 | **0,77** | 0,11 | ×1,6 |
| E6 · Jointure classique (Sort-Merge Join) | 5,79 | 5,31 | 5,68 | 5,59 | 0,25 | |
| E6 · Broadcast Join | 1,85 | 1,96 | 1,80 | **1,87** | 0,08 | ×3,0 |

![Figure 5](output/figures/fig5_performances.png)

**Plans d'exécution** (`explain("formatted")`, enregistrés dans `output/logs/task8_plans_jointure.txt`) : la jointure classique contient un `SortMergeJoin` précédé d'un `Exchange` et d'un `Sort` de chaque côté (les deux tables sont redistribuées) ; la Broadcast Join remplace cette étape par un `BroadcastExchange` du seul référentiel et un `BroadcastHashJoin`. **Capture Spark UI :** `output/screenshots/sparkui_executors_cache_premier_essai.png` (onglet *Executors* du premier essai, décrit ci-dessous).

![Spark UI](output/screenshots/sparkui_executors_cache_premier_essai.png)

**Conclusion de performance.**
- **E1 (×1,4)** : 4 cœurs ne divisent pas le temps par 4 : une partie du travail n'est pas parallèle (planification, métadonnées des fichiers, rapatriement du résultat) et la lecture produit peu de partitions.
- **E2 (×14,7)** : le CSV oblige Spark à analyser le texte de toutes les colonnes ; le Parquet, colonnaire et compressé, ne lit que les 4 colonnes utiles, déjà typées.
- **E3 (×1,3)** : le cache accélère les relectures, mais le gain est modeste car la lecture Parquet est déjà rapide, et il faut d'abord payer la mise en cache. Lors d'un premier essai, la mise en cache de toute la table nettoyée ne tenait pas en mémoire (Spark UI : 2,3 Mio de cache utilisés sur 2,2 Gio, 59,8 Gio lus et 12 Gio de shuffle pour 200 Mo de données) : la version finale écrit l'étape intermédiaire en Parquet au lieu de la mettre en cache.
- **E4 (×2,4)** : 200 partitions pour environ 260 zones créent 200 tâches presque vides ; le coût d'ordonnancement domine. 16 partitions correspondent mieux aux 4 cœurs (en production, l'AQE regroupe automatiquement les petites partitions).
- **E5 (×1,6)** : sur les données partitionnées par mois, Spark ne lit que le dossier d'octobre (`PartitionFilters`) ; sur la copie non partitionnée, il examine tous les fichiers.
- **E6 (×3,0)** — **question métier 5** : la Broadcast Join évite de redistribuer près de 11 millions de trajets ; les 265 zones sont copiées sur chaque exécuteur.

**Limites :** une seule machine, d'autres programmes ouverts, 3 exécutions seulement (écart-type jusqu'à 0,81 s), cache du système de fichiers entre deux exécutions, AQE désactivée. Ces mesures indiquent des tendances et ne prouvent pas qu'une configuration est toujours meilleure, en particulier sur un cluster où le réseau pèse davantage.

## 11. Task 9 — Analyse spécialisée

**Méthode.** Un *flux* est un couple orienté (zone de départ → zone d'arrivée) ; un *corridor* regroupe les deux sens entre deux zones distinctes, et son *asymétrie* mesure le déséquilibre entre les sens (0 = équilibre, 1 = un seul sens). Les périodes sont : *pointe* (lundi–vendredi, 7–9 h et 16–19 h), *creuse semaine* (autres heures des jours de semaine) et *week-end* ; la pointe est comparée aux heures creuses de semaine, en trajets par heure. Les trajets touchant une zone inconnue (264, 265) sont exclus.

**Matrice origine-destination par borough.** **80,0 %** des trajets analysés partent de Manhattan et y arrivent ; Manhattan → Brooklyn 3,4 %, Manhattan → Queens 3,2 %, Queens → Manhattan 5,0 % (aéroports), Brooklyn → Manhattan 1,8 %. Les flux sans Manhattan sont marginaux.

![Figure 6](output/figures/fig6_matrice_od_borough.png)

**Concentration des flux.**

| Indicateur | Valeur |
|---|---|
| Couples possibles (zones connues) | 69 169 |
| Couples observés (au moins 1 trajet) | 43 907 (63,5 %) |
| Part des trajets dans la même zone | 3,4 % |
| Part des 10 premiers couples | 3,3 % |
| Part des 100 premiers couples | 15,6 % |
| Couples nécessaires pour 50 % des trajets | 677 (1,5 % des couples observés) |
| Couples nécessaires pour 80 % des trajets | 2 205 (5,0 % des couples observés) |

![Figure 7](output/figures/fig7_concentration_flux.png)

**Principaux corridors** (25 174 corridors ; les 15 premiers = 6,3 % des trajets, tous internes à Manhattan) :

| Corridor | Trajets | Part | Asymétrie | Durée moy. | Distance moy. | Vitesse moy. |
|---|---:|---:|---:|---:|---:|---:|
| Upper East Side North ↔ Upper East Side South | 125 942 | 1,155 % | 0,08 | 8,3 min | 1,01 mi | 8,3 mph |
| Midtown Center ↔ Upper East Side South | 58 105 | 0,533 % | 0,02 | 10,7 min | 1,03 mi | 6,7 mph |
| Lincoln Square East ↔ Upper West Side South | 46 316 | 0,425 % | 0,01 | 6,3 min | 0,92 mi | 9,4 mph |
| Midtown Center ↔ Upper East Side North | 45 293 | 0,415 % | 0,04 | 15,3 min | 1,87 mi | 8,5 mph |
| Midtown East ↔ Upper East Side South | 43 796 | 0,402 % | 0,10 | 9,5 min | 0,96 mi | 7,1 mph |

**Question métier 1 :** la demande est très concentrée : 677 couples de zones (1,5 % des couples observés) couvrent la moitié des trajets. Les grands corridors sont courts (environ 1 à 2 miles), équilibrés dans les deux sens (asymétrie de 0,00 à 0,14) et lents (5,6 à 10,8 mph ; le plus lent est Penn Station ↔ Times Square, à 5,6 mph).

**Heures de pointe contre heures creuses :**

| Indicateur | Pointe | Creuse semaine | Week-end | Écart pointe / creuse |
|---|---:|---:|---:|---:|
| Trajets par heure | 6 197 | 4 274 | 5 186 | +45,0 % |
| Durée moyenne | 18,3 min | 18,6 min | 17,7 min | −1,6 % |
| Durée médiane | 14,6 min | 15,6 min | 15,3 min | −6,4 % |
| Distance moyenne | 3,12 mi | 3,71 mi | 3,83 mi | −15,9 % |
| Distance médiane | 1,72 mi | 2,10 mi | 2,34 mi | −18,1 % |
| Vitesse moyenne | 9,3 mph | 11,0 mph | 11,9 mph | −15,5 % |
| Montant moyen | 31,04 $ | 31,61 $ | 30,50 $ | −1,8 % |
| Tarif par mile | 6,67 $ | 6,09 $ | 5,81 $ | +9,5 % |

**Question métier 3 :** aux heures de pointe, la demande par heure augmente de 45 %. Les trajets sont plus courts en distance (−15,9 % en moyenne) mais pas en temps (−1,6 %), car la vitesse baisse de 15,5 % : on met presque le même temps pour parcourir moins de distance, et le prix par mile augmente de 9,5 %.

**Nuance : comparaison à corridor constant.** La comparaison globale mélange des trajets de natures différentes : les heures creuses de semaine comprennent la nuit (trajets plus longs et rapides, 17 mph) et la mi-journée. Sur les **10 premiers corridors**, comparés pointe contre heures creuses (figure 8, `output/logs/task9_corridors_pointe_creuse.csv`), la durée moyenne en pointe est **égale ou plus courte dans 9 cas sur 10** (jusqu'à −13,9 % sur Upper East Side North ↔ South), et la vitesse est plus élevée dans 7 cas sur 10. Sur ces trajets courts de Manhattan, la mi-journée est aussi congestionnée que la pointe (8,7 mph dans les deux cas, Task 3). La baisse globale de vitesse aux heures de pointe tient donc en partie à un **effet de composition** (moins de trajets longs et rapides en pointe), et pas seulement à la congestion.

![Figure 8](output/figures/fig8_corridors_pointe_creuse.png)

## 12. Limites et menaces à la validité

- **Qualité et couverture des données.** Seuls les taxis jaunes sont analysés. Les VTC (Uber, Lyft, qui réalisent la majorité des courses avec chauffeur à New York), les taxis verts, les transports en commun, le vélo et la marche sont absents : les résultats décrivent la **clientèle des taxis jaunes**, pas la mobilité de la ville. L'offre de taxis jaunes est elle-même concentrée à Manhattan et aux aéroports, ce qui renforce mécaniquement leur poids.
- **Valeurs manquantes et biais possibles.** 29,7 % des trajets (Flex Fare) n'ont ni nombre de passagers ni code tarifaire ; les pourboires en espèces ne sont pas enregistrés ; 369 274 doublons probables sur la clé métier ont été conservés et peuvent surestimer les volumes jusqu'à environ 3 % ; quelques montants extrêmes restent douteux (tarifs négociés en espèces).
- **Choix des périodes et des seuils.** Trois mois d'automne seulement : la saisonnalité annuelle n'est pas observable, et le mois d'août est atypique (vacances). Les seuils de nettoyage (6 h, 100 miles, 80 mph, 1 000 $), le seuil de 1 000 trajets pour les classements de zones et la définition des heures de pointe (7–9 h et 16–19 h) sont des choix ; leur effet sur les volumes est très faible (0,05 % des trajets pour les quatre seuils), mais d'autres définitions de la pointe déplaceraient légèrement les écarts mesurés.
- **Limites des indicateurs.** Les moyennes sont tirées vers le haut par les trajets d'aéroport (d'où l'usage des médianes) ; la vitesse moyenne est calculée à partir de la distance du taximètre et non de l'itinéraire ; les zones sont de taille très inégale, ce qui pèse sur les flux internes à une zone.
- **Limites de l'environnement d'exécution.** Toutes les mesures de performance ont été faites sur un seul ordinateur portable (4 cœurs, 16 Go) avec d'autres programmes ouverts, et seulement 3 exécutions par configuration.
- **Ce que les données ne permettent pas de conclure.** Les associations observées (heure de pointe et vitesse, zone et revenu) ne prouvent pas de relation de cause à effet. On ne voit que les courses réalisées : ni la demande non satisfaite (clients sans taxi), ni les taxis circulant à vide.

## 13. Contributions individuelles

| Membre | Tâches | Commits | Pull Requests | Contribution précise |
|---|---|---:|---:|---|
| SETBEL Hadjila | 1–3 | *d'après GitHub* | *d'après GitHub* | *à compléter* |
| MAHFOUDH Doua | 4–6 | | | |
| MSILI Yasmine | 7–9 | | | |

## 14. Conclusion générale

À la question centrale, l'analyse de près de 11 millions de trajets apporte trois réponses :
1. **Les flux sont très concentrés dans l'espace** : 80 % des trajets restent dans Manhattan, 677 couples de zones font la moitié des trajets, et le premier corridor (Upper East Side North ↔ South) compte 125 942 trajets.
2. **Volume et revenu ne coïncident pas** : les zones résidentielles produisent le volume, les aéroports la valeur (JFK et LaGuardia : 16,3 % des revenus pour 6,7 % des départs).
3. **Le temps structure la demande et la vitesse** : aux heures de pointe, 45 % de trajets en plus par heure et une vitesse en baisse de 15,5 %, avec des ralentissements jusqu'à −36 % au départ de Brooklyn et du Bronx.

Sur le plan technique, les choix de stockage et d'exécution comptent davantage que la puissance brute : Parquet (×14,7), Broadcast Join (×3,0) et un nombre de partitions adapté (×2,4) font bien mieux que le passage de 1 à 4 cœurs (×1,4).

**Piste d'amélioration :** dédoublonner les 369 274 paires sur la clé métier, ajouter une règle sur le prix par mile pour écarter les montants aberrants, puis étendre l'analyse à une année complète et aux données des VTC (Uber, Lyft).

## 15. Checklist avant remise

- [x] Le notebook s'exécute de haut en bas.
- [x] Les neuf tâches sont traitées.
- [x] Les résultats du rapport correspondent au notebook.
- [ ] Les graphiques et captures sont dans `output/`.
- [ ] Les données brutes ne sont pas dans Git.
- [ ] Les commits et Pull Requests montrent les contributions.
- [ ] Chaque membre sait expliquer le pipeline.
