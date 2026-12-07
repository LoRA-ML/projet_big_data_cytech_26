# Exercice 5 – Prédiction du prix d'une course de taxi

> Si utilisation de python, projet sous UV obligatoire.

Service de machine learning « traditionnel » qui prédit le **prix total payé** (`total_amount`)
d'une course de taxi jaune new-yorkais, à partir des données validées par l'exercice 2 et stockées
dans le Data Lake RustFS.

| Modèle retenu | RMSE | MAE | R² |
|---|---|---|---|
| `HistGradientBoostingRegressor` | **5,92** | **3,50 $** | **0,920** |

Objectif de la consigne : RMSE < 10 ✅

---

## Structure

```
exo5_ml_prediction_service/
├── app.py                  # Interface Streamlit de démonstration (optionnelle)
├── taxi_fare/
│   ├── config.py           # Paramètres (RustFS via .env, chemins, cible)
│   ├── data.py             # Lecture du parquet nyc_clean depuis RustFS
│   ├── features.py         # Variables explicatives (communes entraînement / inférence)
│   ├── validation.py       # Contrôle des données d'entrée + filtrage d'entraînement
│   ├── train.py            # Script d'entraînement et de comparaison des modèles
│   └── predict.py          # Script d'inférence (lot CSV ou course unique)
├── tests/                  # Tests unitaires pytest (26 tests)
├── examples/trips.csv      # Courses d'exemple pour l'inférence
├── models/                 # Modèle entraîné (.joblib, non versionné)
├── pytest.ini
└── .flake8
```

## Prérequis

1. L'infrastructure tourne : `docker compose up -d` (à la racine du projet).
2. Les exercices 1 et 2 ont été exécutés : le parquet validé doit exister dans RustFS
   (`spark-projet/nyc_clean/year=…/month=…/`).
3. Le fichier `.env` à la racine du projet contient les accès RustFS (voir `.env.example`) :

   ```
   S3_ENDPOINT_URL=http://localhost:9000
   S3_ACCESS_KEY=rustfsadmin
   S3_SECRET_KEY=rustfsadmin
   S3_BUCKET=spark-projet
   ```

4. Les dépendances sont installées : `uv sync` (à la racine du projet).

Toutes les commandes ci-dessous se lancent depuis le dossier `exo5_ml_prediction_service/`.

## Utilisation

### Entraînement

```bash
uv run python -m taxi_fare.train                    # échantillon de 1 000 000 de courses
uv run python -m taxi_fare.train --sample-size 0    # toutes les courses
```

Le script compare trois modèles sur le même découpage 80 % / 20 %, affiche RMSE, MAE et R²,
puis sauvegarde le meilleur dans `models/taxi_fare_model.joblib`.

### Inférence

```bash
# Par lot, à partir d'un CSV (colonnes : voir « Contrat d'entrée »)
uv run python -m taxi_fare.predict --input examples/trips.csv
uv run python -m taxi_fare.predict --input examples/trips.csv --output predictions.csv

# Une course unique
uv run python -m taxi_fare.predict --pickup-datetime "2026-08-20 09:00:00" \
  --trip-distance 2.5 --pu-location-id 161 --do-location-id 237
```

Une entrée invalide est refusée avant toute prédiction (code de sortie 1) :

```
Erreur de validation : Données d'entrée invalides : invalid_dropoff_zone (1 ligne(s)), ...
```

### Interface de démonstration (option)

```bash
uv run streamlit run app.py
```

Formulaire de saisie d'une course (date, heure, zones, distance, paiement…), affichage du prix
estimé et des performances du modèle. Si le dashboard de l'exercice 4 tourne déjà sur le port
8501, Streamlit choisit automatiquement le port suivant.

### Tests et qualité du code

```bash
uv run pytest -v     # 26 tests unitaires
uv run flake8        # conformité PEP 8 (longueur de ligne : 100, voir .flake8)
```

---

## Choix de modélisation

### Cible

`total_amount`, le prix total effectivement payé (tarif, taxes, suppléments, péages et pourboire).

### Contrat d'entrée

Seules les informations **connues au moment de la réservation** sont utilisées :

| Colonne | Description | Obligatoire |
|---|---|---|
| `tpep_pickup_datetime` | Date et heure de prise en charge | oui |
| `VendorID` | Fournisseur (1, 2, 6, 7) | oui |
| `RatecodeID` | Type de tarif (1–6, 99) | non (NULL → 99) |
| `passenger_count` | Nombre de passagers (1–8) | non |
| `trip_distance` | Distance **estimée** (0,1 à 100 miles) | oui |
| `PULocationID`, `DOLocationID` | Zones TLC de départ et d'arrivée (1–265) | oui |
| `payment_type` | Mode de paiement (0–6) | oui |

Le caractère facultatif de `RatecodeID` et `passenger_count` reprend l'option B de la
validation de l'exercice 2.

### Variables explicatives (`features.py`)

`hour`, `day_of_week`, `is_weekend` (dérivées de l'heure de départ), `PULocationID`,
`DOLocationID`, `is_airport_trip` (départ ou arrivée à EWR, JFK ou LaGuardia),
`trip_distance`, `RatecodeID`, `passenger_count`, `VendorID`, `payment_type`.

La même fonction `build_features` est utilisée à l'entraînement et à l'inférence.

### Fuites de données évitées

Sont **exclues** toutes les composantes du prix (`fare_amount`, `tip_amount`, `tolls_amount`,
`extra`, `mta_tax`, `improvement_surcharge`, `congestion_surcharge`, `Airport_fee`,
`cbd_congestion_fee`) ainsi que la **durée réelle** de la course, connue seulement à l'arrivée.

`payment_type` est conservé : le client choisit généralement son mode de paiement à l'avance, et
la TLC n'enregistre les pourboires que pour les paiements par carte. Cette variable explique donc
une part importante de l'écart de prix.

### Filtrage des données d'entraînement (`validation.py`)

| Règle | Seuil | Appliquée à |
|---|---|---|
| Codes, zones, champs obligatoires | Contrat TLC (mêmes règles que l'exercice 2) | entraînement et inférence |
| Distance | 0,1 à 100 miles | entraînement et inférence |
| Passagers | 1 à 8 (ou NULL) | entraînement et inférence |
| Durée réelle | 1 min à 3 h | entraînement seulement |
| Prix total | 1 $ à 300 $ | entraînement seulement |

Sur août 2026 : 3 278 987 courses chargées, **150 370 retirées (4,6 %)**, 3 128 617 conservées.
Le seuil de 300 $ ne retire que 1 394 courses. Le RMSE est donc mesuré sur des courses
plausibles.

### Résultats (échantillon de 1 000 000 de courses, test sur 20 %)

| Modèle | RMSE | MAE | R² |
|---|---|---|---|
| `baseline_mean` (prédit toujours la moyenne) | 20,88 | 13,94 $ | 0,000 |
| `ridge` (régression linéaire, one-hot) | 7,38 | 4,55 $ | 0,875 |
| **`hist_gradient_boosting`** | **5,92** | **3,50 $** | **0,920** |

Le modèle retenu réduit l'erreur d'environ 72 % par rapport au modèle naïf. Les zones
(265 modalités, au-delà de la limite de 255 catégories du gradient boosting) sont traitées
comme des variables numériques découpées par intervalles.

---

## Tests unitaires

| Fichier | Contenu |
|---|---|
| `test_validation.py` | Données d'entrée à l'**inférence** (schéma, codes, bornes, champs facultatifs) et à l'**entraînement** (durée, cible, règles du contrat) |
| `test_features.py` | Variables calculées (heure, jour, week-end, aéroport, NULL → 99, NaN conservé) |
| `test_predict.py` | Une prédiction par course, prix jamais négatif, entrée invalide refusée **avant** l'appel au modèle |

Les tests n'accèdent ni à RustFS ni au fichier du modèle (faux modèle), ils s'exécutent en moins
d'une seconde.

## Documentation du code

Les docstrings sont rédigées au format **NumpyDoc** (sections Parameters, Returns, Raises).
`pyment` (v0.3.3) a été exécuté en mode prévisualisation (`pyment -o numpydoc`, avec et sans
`-i numpydoc`). Les patchs générés supprimaient du contenu existant (descriptions des valeurs de
retour, sections Raises) et introduisaient des violations PEP 8 ; ils n'ont pas été appliqués.

## Limites et pistes d'amélioration

- Un seul mois de données (août 2026) : le modèle ne capte pas la saisonnalité.
- La distance est une estimation au moment de la réservation ; en production, elle viendrait
  d'un service de calcul d'itinéraire.
- Aucune course du fournisseur 7 dans les données validées (toutes rejetées à l'exercice 2
  pour des horodatages incohérents) : ce fournisseur est inconnu du modèle.
- Le pourboire reste la principale source d'erreur (il dépend du client).
- Pistes : *target encoding* des zones, optimisation des hyperparamètres, entraînement sur
  plusieurs mois.
