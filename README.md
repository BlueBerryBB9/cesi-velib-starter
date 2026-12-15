# Pipeline Vélib' en temps réel

Le pipeline suit la chaîne API GBFS → Kafka → Spark Structured Streaming → MongoDB. Airflow ne contient que l'ordonnancement : son DAG appelle successivement les scripts de collecte/publication puis de soumission Spark et de vérification MongoDB.

## Démarrage local

Airflow rejoint automatiquement le réseau Compose commun à Kafka, Spark et MongoDB. Il n'utilise ni le socket Docker ni un identifiant de groupe Docker. Le fichier Spark est monté en lecture seule au démarrage dans le Master (`/opt/spark/work-dir/velib_streaming.py`) et dans Airflow (`/opt/airflow/spark/velib_streaming.py`). La soumission reste en mode client, donc le driver lit la copie montée dans Airflow.

```bash
docker compose up --build -d
docker compose ps
```

Au démarrage, Airflow initialise sa base et crée l'utilisateur `admin` (mot de passe `admin`) s'il n'existe pas déjà. Le service est accessible sur <http://localhost:8082>. `velib_realtime_pipeline` s'exécute chaque minute, avec une seule exécution active à la fois. Ces identifiants sont réservés à l'environnement pédagogique local; change-les avant toute exposition réseau.
Le tableau de bord Streamlit est accessible sur <http://localhost:8501>. Il lit MongoDB en lecture seule et actualise les données toutes les 30 secondes.

Les supports de cours et scripts de démonstration sont conservés dans [`references/`](./references/).

## Étapes automatisées

1. `api_to_kafka.py` interroge `station_status.json` et `station_information.json`, joint les flux par `station_id`, ajoute `collected_at`, crée le topic `velib-stations` s'il manque et publie un message JSON par station dans Kafka.
2. `submit_spark_and_verify.py` soumet le script monté à Spark 3.5.6 depuis le réseau Compose, avec les connecteurs Kafka et MongoDB 10.3.0, puis vérifie que `velib.stations` contient des documents.
3. Le dashboard affiche l'état courant et l'historique des changements conservés dans MongoDB.

Le job Spark utilise `availableNow` : il traite les messages disponibles puis termine, ce qui permet à Airflow de lancer le cycle suivant. Il n'y a pas de `docker cp` : Compose monte le script dans les conteneurs au démarrage. Les checkpoints sont conservés dans le volume Docker `airflow_spark_checkpoints`.
Les répertoires temporaires des applications Spark sur le Worker sont créés sous `/tmp/spark-worker-work`; le checkpoint durable du driver reste dans le volume dédié.

## Vérification

Vérifier le topic et les messages :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic velib-stations --from-beginning --max-messages 3
```

Vérifier les résultats MongoDB :

```bash
docker compose exec mongodb mongosh --quiet --eval '
const dbVelib = db.getSiblingDB("velib");
print("stations=" + dbVelib.stations.countDocuments());
print("station_history=" + dbVelib.station_history.countDocuments());
'
```

`stations` contient le dernier état connu par station, `station_history` les changements observés et `station_state` conserve l'empreinte métier utilisée par Spark pour ignorer un relevé inchangé : `collected_at` est ignoré, tandis que `last_reported` et les autres champs métier sont comparés. Les instantanés sont des relevés de disponibilité, pas des locations individuelles.

## Dépannage

```bash
docker compose logs -f airflow
docker compose logs -f dashboard
docker compose logs -f kafka spark-master mongodb
```

Les journaux de démarrage d'Airflow se consultent avec `docker compose logs -f airflow`.
