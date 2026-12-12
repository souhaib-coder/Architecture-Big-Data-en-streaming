r"""Construit (ou reconstruit avec --reset) le flux NiFi via l'API REST :

ConsumeKafka_2_6 (sensors-raw) -> ValidateRecord --valid--> PutHBaseRecord (sensor_history)
                                                 \--valid--> PublishKafka_2_6 (sensors-valid)
                                    invalid/failure--------> PublishKafka_2_6 (sensors-invalid)

python nifi/setup_flow.py [--nifi http://localhost:8080] [--reset]
"""
import argparse
import json
import time
import urllib.request

PG_NAME = "ai4i-ingestion"
API = "http://localhost:8080/nifi-api"

# Schéma de validation (Avro). Les champs non-null sont obligatoires ; Strict Type Checking refuse "ERR" pour un int.
VALIDATION_SCHEMA = json.dumps({
    "type": "record", "name": "SensorEvent", "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "event_time", "type": "string"},
        {"name": "udi", "type": "int"},
        {"name": "product_id", "type": "string"},
        {"name": "type", "type": "string"},
        {"name": "air_temperature", "type": "double"},
        {"name": "process_temperature", "type": "double"},
        {"name": "rotational_speed", "type": "int"},
        {"name": "torque", "type": "double"},
        {"name": "tool_wear", "type": "int"},
        {"name": "machine_failure", "type": "int"},
    ]})


def call(method, path, body=None):
    req = urllib.request.Request(API + path, method=method, headers={"Content-Type": "application/json"},
                                 data=json.dumps(body).encode() if body is not None else None)
    try:
        with urllib.request.urlopen(req) as r:
            txt = r.read()
            return json.loads(txt) if txt else None
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{method} {path} -> {e.code}: {e.read().decode()[:500]}") from None


def check_props(kind, descriptors, props):
    unknown = set(props) - set(descriptors)
    assert not unknown, f"{kind}: propriétés inconnues {unknown} (seraient créées comme dynamiques)"


def service(pg, type_, name, props):
    e = call("POST", f"/process-groups/{pg}/controller-services",
             {"revision": {"version": 0}, "component": {"type": type_, "name": name}})
    check_props(name, e["component"]["descriptors"], props)
    e = call("PUT", f"/controller-services/{e['id']}",
             {"revision": e["revision"], "component": {"id": e["id"], "properties": props}})
    return e["id"]


def processor(pg, type_, name, props, pos, auto_terminate=(), schedule=None):
    e = call("POST", f"/process-groups/{pg}/processors",
             {"revision": {"version": 0}, "component": {"type": "org.apache.nifi." + type_, "name": name,
                                                       "position": {"x": pos[0], "y": pos[1]}}})
    check_props(name, e["component"]["config"]["descriptors"], props)
    config = {"properties": props, "autoTerminatedRelationships": list(auto_terminate)}
    if schedule:
        config["schedulingPeriod"] = schedule
    e = call("PUT", f"/processors/{e['id']}",
             {"revision": e["revision"], "component": {"id": e["id"], "config": config}})
    return e["id"]


def connect(pg, src, dst, rels):
    call("POST", f"/process-groups/{pg}/connections", {"revision": {"version": 0}, "component": {
        "source": {"id": src, "groupId": pg, "type": "PROCESSOR"},
        "destination": {"id": dst, "groupId": pg, "type": "PROCESSOR"},
        "selectedRelationships": rels}})


def set_services_state(pg, state):
    call("PUT", f"/flow/process-groups/{pg}/controller-services", {"id": pg, "state": state})
    for _ in range(60):
        svcs = call("GET", f"/flow/process-groups/{pg}/controller-services")["controllerServices"]
        if all(s["component"]["state"] == state for s in svcs):
            return
        time.sleep(1)
    raise RuntimeError(f"services non {state}: {[(s['component']['name'], s['component'].get('validationErrors')) for s in svcs]}")


def delete_group(pg_entity):
    pg = pg_entity["id"]
    call("PUT", f"/flow/process-groups/{pg}", {"id": pg, "state": "STOPPED"})
    time.sleep(2)
    req = call("POST", f"/process-groups/{pg}/empty-all-connections-requests")
    rid = req["dropRequest"]["id"]
    while not call("GET", f"/process-groups/{pg}/empty-all-connections-requests/{rid}")["dropRequest"]["finished"]:
        time.sleep(1)
    call("DELETE", f"/process-groups/{pg}/empty-all-connections-requests/{rid}")
    set_services_state(pg, "DISABLED")
    fresh = call("GET", f"/process-groups/{pg}")
    call("DELETE", f"/process-groups/{pg}?version={fresh['revision']['version']}")


def main():
    global API
    p = argparse.ArgumentParser()
    p.add_argument("--nifi", default="http://localhost:8080")
    p.add_argument("--reset", action="store_true")
    a = p.parse_args()
    API = a.nifi + "/nifi-api"

    root = call("GET", "/flow/process-groups/root")["processGroupFlow"]
    existing = [g for g in root["flow"]["processGroups"] if g["component"]["name"] == PG_NAME]
    if existing:
        if not a.reset:
            raise SystemExit(f"Le groupe {PG_NAME} existe déjà (utiliser --reset pour le reconstruire)")
        delete_group(existing[0])
    pg = call("POST", f"/process-groups/{root['id']}/process-groups", {
        "revision": {"version": 0}, "component": {"name": PG_NAME, "position": {"x": 0, "y": 0}}})["id"]

    kafka = "kafka:9092"
    reader = service(pg, "org.apache.nifi.json.JsonTreeReader", "JsonReader (infer)",
                     {"schema-access-strategy": "infer-schema"})
    writer = service(pg, "org.apache.nifi.json.JsonRecordSetWriter", "JsonWriter (1 ligne/record)",
                     {"output-grouping": "output-oneline", "schema-access-strategy": "inherit-record-schema"})
    hbase = service(pg, "org.apache.nifi.hbase.HBase_2_ClientService", "HBase",
                    {"ZooKeeper Quorum": "hbase", "ZooKeeper Client Port": "2181", "ZooKeeper ZNode Parent": "/hbase"})

    consume = processor(pg, "processors.kafka.pubsub.ConsumeKafka_2_6", "ConsumeKafka sensors-raw", {
        "bootstrap.servers": kafka, "topic": "sensors-raw", "group.id": "nifi-validator",
        "auto.offset.reset": "earliest"}, (0, 0))
    validate = processor(pg, "processors.standard.ValidateRecord", "ValidateRecord", {
        "record-reader": reader, "record-writer": writer, "invalid-record-writer": writer,
        "schema-access-strategy": "schema-text-property", "schema-text": VALIDATION_SCHEMA,
        "allow-extra-fields": "false", "strict-type-checking": "true",
        "validation-details-attribute-name": "validation.details"}, (0, 250))
    put_hbase = processor(pg, "hbase.PutHBaseRecord", "PutHBaseRecord sensor_history", {
        "record-reader": reader, "HBase Client Service": hbase, "Table Name": "sensor_history",
        "Row Identifier Field Name": "event_id", "Column Family": "d",
        "Field Encoding Strategy": "String"}, (-450, 500), auto_terminate=["success"])
    publish = lambda name, topic, pos: processor(pg, "processors.kafka.pubsub.PublishKafka_2_6", name, {
        "bootstrap.servers": kafka, "topic": topic, "use-transactions": "false",
        "kafka-key": "${kafka.key}"}, pos, auto_terminate=["success"])
    pub_valid = publish("PublishKafka sensors-valid", "sensors-valid", (0, 500))
    pub_invalid = publish("PublishKafka sensors-invalid", "sensors-invalid", (450, 500))

    connect(pg, consume, validate, ["success"])
    connect(pg, validate, put_hbase, ["valid"])
    connect(pg, validate, pub_valid, ["valid"])
    connect(pg, validate, pub_invalid, ["invalid", "failure"])
    for proc in (put_hbase, pub_valid, pub_invalid):  # en cas d'échec, on réessaie (pas de perte de données)
        connect(pg, proc, proc, ["failure"])

    set_services_state(pg, "ENABLED")
    call("PUT", f"/flow/process-groups/{pg}", {"id": pg, "state": "RUNNING"})
    time.sleep(3)
    procs = call("GET", f"/process-groups/{pg}/processors")["processors"]
    bad = [(x["component"]["name"], x["component"].get("validationErrors")) for x in procs
           if x["component"]["state"] != "RUNNING"]
    assert not bad, f"processeurs non démarrés : {bad}"
    print(f"Flux NiFi '{PG_NAME}' démarré : {len(procs)} processeurs RUNNING")


if __name__ == "__main__":
    main()
