# Plateforme Big Data pour un SaaS multi-tenant

Projet **Écosystème Big Data 2** — 5ᵉ année EMSI — année universitaire 2026–2027  
Binôme : **Aymane Zoubir** et **Mouad Ameleab**

Chaîne analytique : `producer.py` → Kafka (topic `orders`) → Spark Structured Streaming → MinIO (Bronze / Silver / Gold) → analyse de graphes (GraphFrames et GraphX).

## 1. Prérequis

- Docker Desktop (Windows, WSL 2), avec au moins 8 Go de RAM disponibles pour Docker.
- Environ 15 Go d’espace disque libre (images Docker, données, checkpoints).
- Accès à Internet au premier lancement (téléchargement des images et des paquets Spark).

## 2. Versions utilisées

| Composant | Version / source |
|---|---|
| Spark | 3.5.3 (Scala 2.12), mode standalone : 1 Master + 2 Workers |
| Image Spark / Jupyter | `quay.io/jupyter/pyspark-notebook:spark-3.5.3` (Master, Workers et Jupyter partagent la même image) |
| Kafka | `apache/kafka:3.8.0`, mode KRaft (listeners : `kafka:9092` interne, `localhost:9094` externe) |
| MinIO | `bitnamilegacy/minio:latest` (pas de console web : vérifications avec `mc`) |
| Connecteur Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Accès S3 (MinIO) | `org.apache.hadoop:hadoop-aws:3.3.4` et `com.amazonaws:aws-java-sdk-bundle:1.12.262` |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` |
| GraphFrames | `graphframes:graphframes:0.8.4-spark3.5-s_2.12`, dépôt `https://repos.spark-packages.org/` |
| GraphX | module `spark-graphx` fourni avec Spark 3.5.3 (Scala 2.12) |
| Générateur | `producer.py` (Python ; `kafka-python` pour le mode Kafka) |

Les paquets Spark sont téléchargés automatiquement par `spark.jars.packages` à la création de la `SparkSession` (première exécution plus longue). Le module Python de GraphFrames est lu directement depuis le JAR (voir `notebooks/partie6_graphs.ipynb`).

## 3. Démarrage de l’environnement

```powershell
docker compose up -d
docker compose ps
```

Services et ports :

| Service | Port | Rôle |
|---|---|---|
| Spark Master UI | http://localhost:8080 | doit afficher 2 Workers ALIVE |
| Jupyter | http://localhost:8888 (token `bigdata`) | notebooks, dossier `work` |
| Spark UI de l’application | http://localhost:4040 | DAG, stages |
| MinIO (API S3) | `localhost:9000` (`minioadmin` / `minioadmin`) | bucket `lake` |
| Kafka (externe) | `localhost:9094` | |

Le bucket `lake` et le topic `orders` (3 partitions) sont créés automatiquement au démarrage. Vérifications :

```powershell
docker compose logs kafka-init
docker compose exec minio mc ls local
```

Le statut « unhealthy » affiché par `docker compose ps` pour les conteneurs Spark vient du test de santé de l’image Jupyter et n’a pas d’incidence.

## 4. Arborescence du dépôt

```
docker-compose.yml          environnement complet
data/
  producer.py               générateur d'événements (modes file et kafka)
  restaurants.json          référentiel (200 restaurants, JSON Lines)
  graphx_analysis.scala     analyse GraphX (Partie 6)
notebooks/
  partie1_cluster.ipynb     Partie 1 : SparkSession
  partie2_rdd.ipynb         Partie 2 : RDD
  partie3_dataframes.ipynb  Partie 3 : DataFrames, SQL, UDF, Parquet
  partie4_streaming.ipynb   Partie 4 : Structured Streaming depuis Kafka
  partie5_pipeline.ipynb    Partie 5 : pipeline Silver / Gold (Delta)
  partie6_graphs.ipynb      Partie 6 : GraphFrames
```

Organisation du bucket `lake` :

```
lake/
  bronze/history/orders_history.jsonl     historique (Parties 2 et 3)
  bronze/ref/restaurants.json             référentiel
  bronze/orders_raw/                      flux brut (Partie 4)
  silver/orders_history/                  Parquet partitionné par city (Partie 3)
  silver/orders_clean/                    Parquet partitionné par city et date (Partie 5)
  gold/kpi_city_10min/                    table Delta (Partie 5)
  graph/input/{vertices,edges}/           graphe multi-tenant (Partie 6)
  gold/graph_analysis/                    exports de la Partie 6, séparés par tenant
  checkpoints/                            checkpoints Structured Streaming
```

## 5. Exécution, partie par partie

Chaque notebook commence par une cellule qui crée la `SparkSession` (même configuration S3A) ; ne gardez qu’un seul notebook actif à la fois, car une application occupe les 4 cœurs du cluster (`spark.stop()` pour la libérer).

### Parties 1 à 3 (batch)

1. Générer l’historique (le fichier est exclu de Git par `.gitignore`) :
   ```powershell
   docker compose exec jupyter python /home/jovyan/data/producer.py --mode file --n 50000
   ```
2. Copier les données dans MinIO :
   ```powershell
   docker cp data/orders_history.jsonl minio:/tmp/orders_history.jsonl
   docker compose exec minio mc cp /tmp/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl
   docker cp data/restaurants.json minio:/tmp/restaurants.json
   docker compose exec minio mc cp /tmp/restaurants.json local/lake/bronze/ref/restaurants.json
   ```
3. Exécuter `partie1_cluster`, `partie2_rdd` puis `partie3_dataframes`.

### Parties 4 et 5 (streaming)

1. Installer le client Kafka dans le conteneur Jupyter (à refaire si le conteneur est recréé) :
   ```powershell
   docker compose exec jupyter pip install kafka-python
   ```
2. Repartir d’un topic propre (le producteur numérote les commandes à partir de `ORD-0000001` à chaque lancement : plusieurs lancements dans le même topic produiraient des `order_id` identiques) :
   ```powershell
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic orders
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic orders --partitions 3 --replication-factor 1
   ```
3. Lancer le producteur dans un terminal séparé et le laisser tourner :
   ```powershell
   docker compose exec jupyter python /home/jovyan/data/producer.py --mode kafka --rate 20
   ```
4. Exécuter `partie4_streaming`, puis `partie5_pipeline`. Les sorties du sink console apparaissent dans les logs du conteneur :
   ```powershell
   docker compose logs --tail 150 jupyter
   ```
5. Reprise sur offsets : arrêter les requêtes, laisser tourner le producteur, relancer les mêmes cellules `start()` avec les mêmes chemins de checkpoint. Les offsets de reprise sont dans `lake/checkpoints/silver_orders_clean/offsets/`.

### Partie 6 (graphes)

1. `partie6_graphs.ipynb` : génère le graphe (`lake/graph/input/`), contrôle l’isolation entre tenants, puis exécute l’analyse GraphFrames (motifs `find`, degrés, règles d’anomalies) et exporte les résultats dans `lake/gold/graph_analysis/`.
2. Analyse GraphX en Scala (le script est dans `data/`) :
   ```powershell
   docker compose exec jupyter /usr/local/spark/bin/spark-shell --master "local[2]" `
     --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 `
     --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 `
     --conf spark.hadoop.fs.s3a.access.key=minioadmin --conf spark.hadoop.fs.s3a.secret.key=minioadmin `
     --conf spark.hadoop.fs.s3a.path.style.access=true --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false `
     --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem `
     --conf spark.sql.shuffle.partitions=4 -i /home/jovyan/data/graphx_analysis.scala
   ```
   Le script affiche `GRAPHX-TERMINE` et écrit `graphx_metrics` et `graphx_timings` dans `lake/gold/graph_analysis/`. Il s’exécute en mode local car le graphe est très petit (432 sommets).
3. Retourner dans le notebook pour la comparaison des degrés GraphX / GraphFrames.

## 6. Preuves et vérifications utiles

```powershell
docker compose exec minio mc ls --recursive local/lake/
docker compose exec minio mc ls local/lake/gold/graph_analysis/
```

## 7. Points d’attention

- Les Workers utilisent `--work-dir /tmp/spark-work` : l’image exécute Spark avec un utilisateur non root et ne peut pas écrire dans `/usr/local/spark/work`.
- Le streaming écrit de nombreux petits fichiers (déclenchement toutes les 30 s) ; en production, une compaction (`OPTIMIZE` Delta) serait nécessaire.
- Ne pas lancer `docker system prune --volumes` : cela supprimerait les volumes `minio-data` et `kafka-data` (donc les couches Bronze, Silver, Gold).
- Les données sont simulées : les différences entre villes ou tenants n’ont pas de signification métier, et les anomalies de la Partie 6 sont injectées volontairement pour valider les règles d’alerte.
