# Architecture Big Data en streaming : maintenance prédictive AI4I 2020

Kafka · NiFi · HBase · Spark Structured Streaming · Spark ML · Zeppelin, le tout dans Docker Compose.

```
producer.py ─► Kafka "sensors-raw" ─► NiFi : ConsumeKafka_2_6 ─► ValidateRecord ─┬ valid ─► PutHBaseRecord  (HBase sensor_history)
(CSV AI4I, ~2 % de messages                                                       │        └► PublishKafka "sensors-valid"
 volontairement invalides)                                                        └ invalid/failure ─► PublishKafka "sensors-invalid"

train.py  : historique HBase (Thrift) ─► LogisticRegression / DecisionTree / RandomForest / GBT ─► meilleur AUC-PR ─► /models/best
stream.py : Spark Structured Streaming lit "sensors-valid" ─► PipelineModel ─► parquet /data/predictions
Zeppelin  : notebook « AI4I - Prédictions temps réel » (%spark.sql)
```

## Choix techniques

| Sujet | Choix | Pourquoi |
|---|---|---|
| Dataset | AI4I 2020 (UCI), 10 000 lignes | Classification panne / pas panne, adaptée à la comparaison de modèles |
| Historique / flux | 80 % des lignes (8 000) = historique, 20 % (2 000) = flux temps réel | L'historique passe par **tout** le pipeline jusqu'à HBase |
| NiFi | 1.28.1 | NiFi 2.x a supprimé les processeurs HBase |
| Validation | Schéma Avro + Strict Type Checking | Champ manquant ou mauvais type → `invalid` ; JSON cassé → `failure` ; les deux vont dans `sensors-invalid` |
| Fuite de label | TWF, HDF, PWF, OSF, RNF exclues | Ce sont les sous-types de la panne à prédire |
| Features | écart de température, puissance (couple × ω), usure × couple, type (one-hot) | Inspirées des modes de panne HDF/PWF/OSF |
| Déséquilibre | Poids de classe inverses à la fréquence (3,4 % de pannes) | Sans cela, les modèles prédisent toujours « pas de panne » |
| Métrique de sélection | AUC-PR | Plus pertinente que l'accuracy ou l'AUC-ROC sur des classes déséquilibrées |
| Prétraitement | Intégré au `PipelineModel` (SQLTransformer, StringIndexer, OneHot, Scaler) | Le streaming applique exactement le même traitement qu'à l'entraînement |
| Lecture HBase | Thrift + happybase | Suffisant pour ~10⁴ lignes (passer au connecteur hbase-spark au-delà) |

## Lancement (Windows, PowerShell, Docker Desktop ≥ 8 Go alloués)

```powershell
docker compose up -d --build
```
Attendre environ 1 minute que NiFi et HBase démarrent, puis :

> **Persistance** : les données HBase, les topics Kafka et le flux NiFi sont stockés *dans* les conteneurs.
> Utiliser `docker compose stop` / `docker compose start` pour les conserver. Après un `docker compose down`, refaire les étapes 1 à 4.
> Seuls `data/`, `models/` et le notebook (dossiers montés) survivent à un `down`.

```powershell
# 1. Topics Kafka + table HBase
foreach ($t in "sensors-raw","sensors-valid","sensors-invalid") { docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $t --partitions 1 --replication-factor 1 }
"create 'sensor_history','d'" | docker compose exec -T hbase hbase shell -n

# 2. Flux NiFi (ajouter --reset pour le reconstruire)
python nifi/setup_flow.py

# 3. Historique -> Kafka -> NiFi -> HBase
docker compose exec producer python producer.py history

# 4. Entraînement + sélection du meilleur modèle (attendre ~20 s que NiFi ait tout écrit dans HBase :
#    la 1re ligne affichée doit être « Historique HBase : 7854 lignes »)
docker compose exec spark spark-submit --driver-memory 1500m /app/train.py

# 5. Streaming (laisser tourner) ; ATTENDRE que la console affiche "Batch: 0" (~1 min),
#    car le job lit à partir de l'offset "latest", puis envoyer le flux dans un 2e terminal
docker compose exec spark spark-submit --driver-memory 1200m /app/stream.py
docker compose exec producer python producer.py stream --rate 20

# 6. Notebook Zeppelin
python zeppelin/create_note.py
```

Interfaces : NiFi <http://localhost:8080/nifi> · Zeppelin <http://localhost:8081> · HBase <http://localhost:16010> · Spark UI <http://localhost:4040> (pendant un job).

## Tests

```powershell
docker compose exec producer python -m pytest -q -p no:cacheprovider /tests/test_producer.py
docker compose exec -w /tmp spark python3 -m pytest -q -p no:cacheprovider /tests/test_spark.py
docker compose exec spark spark-submit /tests/check_pipeline.py
```

* `test_producer.py` (4 tests) : typage des événements, absence des colonnes qui fuient le label, découpage 80/20, messages invalides qui violent réellement le schéma.
* `test_spark.py` (3 tests) : calcul des features, équilibrage des poids, entraînement + sélection + prédiction (type inconnu toléré, lignes incomplètes ignorées).
* `check_pipeline.py` (test de bout en bout, 11 vérifications, à lancer après les étapes 3 à 5) : chaque message invalide injecté arrive dans `sensors-invalid` et nulle part ailleurs, HBase contient exactement les messages valides, chaque événement valide du flux a une prédiction bien formée.

## Résultats obtenus (11/12/2026)

Entraînement sur l'historique HBase : 7 854 lignes valides, dont 296 pannes. Évaluation sur un jeu de test de 20 % :

| Modèle | AUC-PR | AUC-ROC | Précision | Rappel | F1 |
|---|---|---|---|---|---|
| **RandomForest (retenu)** | **0,868** | 0,966 | 0,953 | 0,732 | **0,828** |
| GBT | 0,826 | 0,972 | 0,484 | 0,786 | 0,599 |
| DecisionTree | 0,538 | 0,724 | 0,285 | 0,732 | 0,410 |
| LogisticRegression | 0,445 | 0,937 | 0,183 | 0,857 | 0,302 |

Limite : le modèle est choisi sur le même jeu de test que celui des métriques affichées, qui sont donc légèrement optimistes (un jeu de validation séparé corrigerait ce biais).

Réentraînement : NiFi ajoute aussi les événements du flux à HBase, donc l'historique grossit. Après un nouvel entraînement, n'évaluer le modèle que sur des données *nouvelles*, pas en rejouant le même flux.

Flux temps réel : 2 000 messages envoyés, dont 52 rejetés par NiFi. Les 1 948 messages valides ont été traités en 24 micro-batches de 5 s. Sur ces événements : 39 pannes réelles, 27 pannes prédites, 24 vraies détections (précision 0,89, rappel 0,62), accuracy 0,991.

## Arborescence

```
docker-compose.yml        infrastructure (6 conteneurs, mémoire limitée)
producer/producer.py      simulateur de capteurs -> Kafka
nifi/setup_flow.py        construit le flux NiFi via l'API REST
spark/common.py           schéma + prétraitement partagé
spark/train.py            entraînement multi-modèles depuis HBase
spark/stream.py           prédictions en streaming
zeppelin/create_note.py   crée et exécute le notebook de visualisation
tests/                    tests unitaires + test de bout en bout
data/ai4i2020.csv         dataset (UCI)
```
