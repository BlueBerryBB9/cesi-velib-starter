# Pipeline Vélib' en temps réel

Le pipeline suit la chaîne API GBFS → Kafka → Spark Structured Streaming → MongoDB. Airflow orchestre les étapes avec l'API TaskFlow (`@dag` et `@task`), du script de collecte jusqu'à la soumission Spark et la vérification MongoDB.

Versions et compatibilité :
- Airflow 3.4.1 est la version stable la plus récente; son image et ses dépendances utilisent Python 3.14.
- Spark 4.3.0 et son connecteur Kafka 4.3.0 utilisent Scala 2.13. L'image Spark installe Python 3.14 pour correspondre au driver Airflow; Arrow UDF est désactivé pour éviter d'ajouter PyArrow au worker.
- Kafka 4.3.2 est compatible avec la prise en charge Kafka documentée de `kafka-python` 3.0.13; son répertoire de logs est conservé dans le volume `kafka_data`.
- MongoDB reste en 7.0.17 pour réutiliser son volume sans migration majeure implicite : MongoDB 9 nécessite d'abord une mise à niveau vers 8. PyMongo 4.20.2 suit la contrainte officielle d'Airflow.

Pour résoudre les imports du DAG dans Pylance en local, installe Python 3.14 puis crée l'environnement de développement configuré dans `.vscode/settings.json` :

```bash
python3.14 -m venv .venv-airflow
source .venv-airflow/bin/activate
pip install -r airflow/requirements-dev.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.14.txt
```

## Démarrage local

Airflow rejoint automatiquement le réseau Compose commun à Kafka, Spark et MongoDB. Il n'utilise ni le socket Docker ni un identifiant de groupe Docker. Le fichier Spark est monté en lecture seule au démarrage dans le Master (`/opt/spark/work-dir/velib_streaming.py`) et dans Airflow (`/opt/airflow/spark/velib_streaming.py`). La soumission reste en mode client, donc le driver lit la copie montée dans Airflow.

```bash
docker compose up --build -d
docker compose ps
```

Au démarrage, Airflow initialise sa base et crée l'utilisateur `admin`. Son mot de passe est généré automatiquement et affiché dans les journaux du conteneur (`docker compose logs airflow`). Le service est accessible sur <http://localhost:8082>. `velib_realtime_pipeline` s'exécute chaque minute. Ces identifiants sont réservés à l'environnement pédagogique local; protège le service avant toute exposition réseau.
Le tableau de bord Streamlit est accessible sur <http://localhost:8501>. Il lit MongoDB en lecture seule et actualise les données toutes les 30 secondes.

Les supports de cours et scripts de démonstration sont conservés dans [`references/`](./references/).

## Étapes automatisées

1. `api_to_kafka.py` interroge `station_status.json` et `station_information.json`, joint les flux par `station_id`, ajoute `collected_at`, crée le topic `velib-stations` s'il manque et publie un message JSON par station dans Kafka.
2. `submit_spark_and_verify.py` soumet le script monté à Spark 4.3.0 depuis le réseau Compose, avec les connecteurs Kafka 4.3.0 et MongoDB 11.2.0, puis vérifie que `velib.stations` contient des documents.
3. Le dashboard affiche l'état courant et l'historique des changements conservés dans MongoDB. Dans l'onglet « Recommandation », saisissez une adresse pour trouver séparément la station la plus proche avec un vélo mécanique et celle avec un vélo électrique. L'adresse est géocodée par le service public de la Géoplateforme de l'IGN; les distances sont à vol d'oiseau.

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

