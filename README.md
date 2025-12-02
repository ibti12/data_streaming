Parfait ! On peut ajouter ces instructions à la section Lab 2 dans ton README pour que ce soit clair quels scripts lancer. Voici une version mise à jour du README.md avec ces détails inclus :

```markdown
# Streaming Labs - E-Commerce Orders

Ce repository contient deux laboratoires Spark Streaming pour le suivi et l'analyse des commandes e-commerce en temps réel.

## Structure du repository

```

Course-STREAMING/
├── spark-streaming-lab1/
│   ├── generate_orders.py        # Générateur de commandes pour Lab 1
│   └── streaming_app.py          # Application Spark Streaming Lab 1
├── spark-streaming-lab2/
│   ├── generate_orders.py        # Générateur de commandes pour Lab 2
│   ├── lab2_high_value.py        # Application Spark Streaming Lab 2 (high-value & metrics)
│   ├── lab2_sum_with_file.py     # Agrégation COUNT
│   ├── sum_aggregation.py        # Agrégation SUM
│   ├── multiple_aggregations.py  # Plusieurs métriques par produit
│   └── output_modes_comparison.py # Comparaison COMPLETE vs UPDATE
└── README.md

````

## Lab 1 - Streaming de base

- **Objectif :** Lire un flux de commandes JSON, effectuer une agrégation simple et afficher les résultats en console.
- **Scripts :**
  - `generate_orders.py` : Génère des fichiers JSON simulant les commandes.
  - `streaming_app.py` : Lit le flux JSON et affiche les résultats.

## Lab 2 - Agrégations avancées et filtrage

- **Objectif :** 
  - Filtrer les commandes à haute valeur (> $500)
  - Calculer les métriques par produit et par client
  - Segmenter les clients (VIP, Regular, New)
  - Calculer le revenu par article pour chaque produit
- **Scripts :**
  - `generate_orders.py` : Générateur de commandes pour Lab 2
  - `lab2_high_value.py` : Application Spark Streaming avancée avec pré-agrégation et métriques

### **Step 7.3: Run Aggregations (Terminal 2)**

Choisir quel script exécuter :

- **Option 1: Count Aggregation**
```bash
py lab2_sum_with_file.py
````

* **Option 2: Sum Aggregation**

```bash
py sum_aggregation.py
```

* **Option 3: Multiple Aggregations**

```bash
py multiple_aggregations.py
```

* **Option 4: Output Modes Comparison**

```bash
py output_modes_comparison.py
```

## Instructions pour lancer les labs

1. Installer Spark et Python (avec `pyspark`)
2. Lancer le générateur de commandes dans un terminal :

   ```bash
   python generate_orders.py
   ```
3. Lancer l’application Spark Streaming dans un autre terminal, en fonction du lab ou de l’option choisie.
4. Les résultats apparaîtront en console au fur et à mesure que les fichiers JSON sont générés.

## Monitoring et performance

* Accéder à l’interface Spark UI : [http://localhost:4040](http://localhost:4040)
* Surveiller :

  * **Processing Time** : temps de traitement par micro-batch
  * **Input Rate** : nombre de commandes par seconde
  * **State Memory** : taille de l’état pour les agrégations
  * **Batch Duration** : durée de traitement de chaque micro-batch


Veux‑tu que je fasse ça ?
```
