# Projet CESI — Vélib' Real-Time Analytics

Socle technique Docker pour le projet fil rouge. Ce dépôt fournit uniquement les services nécessaires au démarrage de l'environnement et un petit script de vérification/consultation des deux API Vélib'. **Le pipeline de données reste à concevoir et à développer par les apprenants.**

## Technologies démarrées

- Apache Kafka — `localhost:9092`
- Apache Spark Master — `spark://localhost:7077`
- Spark Master UI — http://localhost:8080
- Spark Worker UI — http://localhost:8081
- MongoDB — `mongodb://localhost:27017`

Les données Kafka, Spark et MongoDB sont conservées dans des volumes Docker nommés.

## Prérequis

- Docker Engine
- Docker Compose v2 (`docker compose`)
- Python 3.10+ uniquement pour exécuter le script local

## 1. Démarrer les services

Depuis la racine du dépôt :

```bash
docker compose up -d
```

Vérifier l'état des conteneurs :

```bash
docker compose ps
```

Consulter les journaux :

```bash
docker compose logs -f
```

Arrêter les services sans supprimer les données :

```bash
docker compose down
```

Réinitialiser également les données persistées (attention : suppression des volumes) :

```bash
docker compose down -v
```

## 2. Vérifier les API Vélib'

Le script `scripts/velib_live.py` interroge les deux endpoints publics et affiche un aperçu dans le terminal. Il ne publie rien dans Kafka, n'enregistre rien dans MongoDB et ne réalise pas le pipeline du projet.

### Créer et activer un environnement Python (facultatif)

Linux / macOS :

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python scripts/velib_live.py
```

Windows PowerShell :

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python scripts/velib_live.py
```

Le script actualise l'affichage toutes les 60 secondes. Arrêt avec `Ctrl+C`.

## Jour 1 - Producteur Kafka et consommation Spark

### Dépendances

Après avoir créé et activé l'environnement virtuel :

```bash
pip install -r requirements.txt
```

### Créer le topic Kafka

```bash
docker exec cesi-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic velib-stations \
  --partitions 1 --replication-factor 1
```

Vérifier les topics :

```bash
docker exec cesi-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

### Publier les données Vélib'

Dans un premier terminal :

```bash
python src/velib_producer.py
```

Le producteur interroge les API d'état et d'information toutes les 60 secondes (paramètre `VELIB_REFRESH_SECONDS`) et publie un message JSON par station dans `velib-stations`. Les deux flux sont rapprochés par `station_id`. Chaque message contient les compteurs disponibles, l'état de la station, `last_reported`, `collected_at` et, lorsque disponible, le nom, les coordonnées et la capacité de la station.

Vérifier la réception avec le consommateur Kafka inclus dans Kafka :

```bash
docker exec cesi-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic velib-stations --from-beginning
```

Arrêter le consommateur avec `Ctrl+C`.

### Lire le flux avec Spark

Avec les services Docker démarrés, lancer l'application depuis le conteneur Spark compatible avec Spark 3.5.6 :

```bash
docker cp src/velib_kafka_spark.py cesi-spark-master:/tmp/velib_kafka_spark.py
docker exec cesi-spark-master mkdir -p /tmp/.ivy2
docker exec -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 cesi-spark-master \
  /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 \
  /tmp/velib_kafka_spark.py
```

Spark se connecte à Kafka, parse la valeur JSON selon un schéma explicite et affiche les lignes structurées dans la console. L'interface du cluster Spark reste disponible sur http://localhost:8080.

### Endpoints utilisés

Flux de disponibilité :

https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json

Informations descriptives des stations :

https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json

## 3. Travail à réaliser par les apprenants

À partir de ce socle, les apprenants doivent notamment concevoir et réaliser :

1. Le producteur Python et la collecte périodique.
2. La création et l'utilisation du topic Kafka `velib-stations`.
3. La consommation et les traitements avec Spark Structured Streaming.
4. Les transformations, agrégations et checkpoints.
5. La persistance des données ou indicateurs dans MongoDB.
6. La restitution des résultats et la documentation du projet.

Aucun code de pipeline, topic précréé, job Spark ou schéma MongoDB n'est fourni volontairement.

## Remarques

- Les ports exposés sont destinés à un environnement pédagogique local.
- Les identifiants de connexion ne sont pas configurés : MongoDB est démarré sans authentification pour simplifier le TP local. Ne pas exposer cet environnement sur un réseau public.
- Kafka est configuré en mode KRaft mono-nœud, adapté à un atelier local et non à la production.
- Les instantanés successifs de l'API ne représentent pas des événements individuels de location.
# cesi-velib-starter
