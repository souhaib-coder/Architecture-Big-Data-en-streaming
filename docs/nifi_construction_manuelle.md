# Construire le flux NiFi `ai4i-ingestion` à la main (NiFi 1.28, http://localhost:8080/nifi)

Même résultat que `nifi/setup_flow.py`, mais par glisser-déposer dans l'interface.

## 0. Supprimer le flux créé par le script (s'il existe)
1. Clic droit sur le groupe `ai4i-ingestion` → **Stop**.
2. Clic droit → **Empty all queues**.
3. Entrer dans le groupe → clic droit sur le fond → **Configure** → onglet **Controller Services** → ⚡ **Disable** sur chaque service.
4. Revenir au niveau racine (`NiFi Flow` en bas) → sélectionner le groupe → **Delete**.

> Garder le même **Group ID** `nifi-validator` (étape 3) : Kafka a mémorisé où ce groupe s'est arrêté,
> donc le nouveau flux ne relira pas les messages déjà traités.

## 1. Process Group
Glisser l'icône **Process Group** (5ᵉ icône de la barre du haut) sur le canevas → nom `ai4i-ingestion` → **Add**. Double-cliquer dessus pour entrer.

## 2. Controller Services
Clic droit sur le fond → **Configure** → **Controller Services** → **+** :

| Type | Nom | Propriétés |
|---|---|---|
| `JsonTreeReader` | `JsonReader (infer)` | Schema Access Strategy = **Infer Schema** |
| `JsonRecordSetWriter` | `JsonWriter (1 ligne/record)` | Schema Write Strategy : laisser par défaut · Schema Access Strategy = **Inherit Record Schema** · Output Grouping = **One Line Per Object** |
| `HBase_2_ClientService` | `HBase` | ZooKeeper Quorum = `hbase` · ZooKeeper Client Port = `2181` · ZooKeeper ZNode Parent = `/hbase` |

(Renommer via l'onglet **Settings** → Name.) Ne pas les activer tout de suite.

## 3. Processeurs (glisser l'icône **Processor**, 1ʳᵉ icône, puis chercher le type)

Pour chacun : double-clic → onglet **Settings** (nom), **Properties**, et **Relationships** (cases *terminate*).

**a) `ConsumeKafka_2_6`** → nom `ConsumeKafka sensors-raw`
- Kafka Brokers = `kafka:9092`
- Topic Name(s) = `sensors-raw`
- Group ID = `nifi-validator`
- Offset Reset = `earliest`

**b) `ValidateRecord`** → nom `ValidateRecord`
- Record Reader = `JsonReader (infer)`
- Record Writer = `JsonWriter (1 ligne/record)`
- Record Writer for Invalid Records = `JsonWriter (1 ligne/record)`
- Schema Access Strategy = **Use Schema Text Property**
- Schema Text = (coller tel quel)
  ```json
  {"type": "record", "name": "SensorEvent", "fields": [{"name": "event_id", "type": "string"}, {"name": "event_time", "type": "string"}, {"name": "udi", "type": "int"}, {"name": "product_id", "type": "string"}, {"name": "type", "type": "string"}, {"name": "air_temperature", "type": "double"}, {"name": "process_temperature", "type": "double"}, {"name": "rotational_speed", "type": "int"}, {"name": "torque", "type": "double"}, {"name": "tool_wear", "type": "int"}, {"name": "machine_failure", "type": "int"}]}
  ```
- Allow Extra Fields = `false`
- Strict Type Checking = `true`
- Validation Details Attribute Name = `validation.details`

**c) `PutHBaseRecord`** → nom `PutHBaseRecord sensor_history`
- Record Reader = `JsonReader (infer)`
- HBase Client Service = `HBase`
- Table Name = `sensor_history`
- Row Identifier Field Name = `event_id`
- Column Family = `d`
- Field Encoding Strategy = **String**
- Relationships : cocher *terminate* sur **success**

**d) `PublishKafka_2_6`** → nom `PublishKafka sensors-valid`
- Kafka Brokers = `kafka:9092` · Topic Name = `sensors-valid` · Use Transactions = `false` · Kafka Key = `${kafka.key}`
- Relationships : *terminate* sur **success**

**e) `PublishKafka_2_6`** → nom `PublishKafka sensors-invalid`
- Pareil que d) avec Topic Name = `sensors-invalid`

## 4. Connexions (survoler un processeur, tirer la flèche vers la cible)

| De | Vers | Relation(s) à cocher |
|---|---|---|
| ConsumeKafka sensors-raw | ValidateRecord | `success` |
| ValidateRecord | PutHBaseRecord sensor_history | `valid` |
| ValidateRecord | PublishKafka sensors-valid | `valid` |
| ValidateRecord | PublishKafka sensors-invalid | `invalid` **et** `failure` |
| PutHBaseRecord, PublishKafka valid, PublishKafka invalid | **lui-même** (tirer la flèche puis la relâcher sur le même processeur) | `failure` (réessai, pas de perte) |

## 5. Démarrage
1. Configure → Controller Services → ⚡ **Enable** les 3 services.
2. Clic droit sur le fond → **Start**. Les 5 processeurs doivent passer au triangle vert ▶, sans ⚠.

