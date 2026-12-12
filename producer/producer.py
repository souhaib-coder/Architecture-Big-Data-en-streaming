"""Simule des capteurs à partir du CSV AI4I 2020 et publie des événements JSON dans Kafka.

  python producer.py history            # 80 % du dataset, à pleine vitesse -> historique HBase
  python producer.py stream --rate 5    # 20 % restants, N msg/s -> flux temps réel
Environ 2 % des messages sont volontairement invalides (pour démontrer ValidateRecord).
Les ids des messages invalides sont écrits dans /data/invalid_ids_<mode>.txt pour les tests.
"""
import argparse
import csv
import json
import random
import time
from datetime import datetime, timezone

RENAME = {
    "UDI": "udi",
    "Product ID": "product_id",
    "Type": "type",
    "Air temperature [K]": "air_temperature",
    "Process temperature [K]": "process_temperature",
    "Rotational speed [rpm]": "rotational_speed",
    "Torque [Nm]": "torque",
    "Tool wear [min]": "tool_wear",
    "Machine failure": "machine_failure",
}
FLOATS = {"air_temperature", "process_temperature", "torque"}
INTS = {"udi", "rotational_speed", "tool_wear", "machine_failure"}
HISTORY_FRACTION = 0.8


def to_event(row):
    """Ligne CSV -> événement typé (les sous-types de panne TWF/HDF/... sont ignorés : fuite de label)."""
    ev = {}
    for src, dst in RENAME.items():
        v = row[src]
        ev[dst] = float(v) if dst in FLOATS else int(v) if dst in INTS else v
    ev["event_id"] = f"{ev['udi']:05d}"
    ev["event_time"] = datetime.now(timezone.utc).isoformat()
    return ev


def corrupt(ev, rng):
    """Retourne (payload str) violant le schéma : champ manquant, mauvais type ou JSON cassé."""
    kind = rng.choice(["missing", "type", "malformed"])
    bad = dict(ev)
    if kind == "missing":
        bad.pop("torque")
    elif kind == "type":
        bad["rotational_speed"] = "ERR"
    else:
        return json.dumps(bad)[:-5]
    return json.dumps(bad)


def split_rows(rows):
    cut = int(len(rows) * HISTORY_FRACTION)
    return rows[:cut], rows[cut:]


def build_messages(rows, invalid_rate, seed=42):
    """Génère [(event_id, payload, is_valid)]."""
    rng = random.Random(seed)
    out = []
    for row in rows:
        ev = to_event(row)
        if rng.random() < invalid_rate:
            out.append((ev["event_id"], corrupt(ev, rng), False))
        else:
            out.append((ev["event_id"], json.dumps(ev), True))
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["history", "stream"])
    p.add_argument("--csv", default="/data/ai4i2020.csv")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topic", default="sensors-raw")
    p.add_argument("--rate", type=float, default=5.0, help="msg/s en mode stream")
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--invalid-rate", type=float, default=0.02)
    a = p.parse_args()

    from confluent_kafka import Producer

    with open(a.csv, newline="", encoding="utf-8-sig") as f:  # le CSV UCI a un BOM
        rows = list(csv.DictReader(f))
    history, live = split_rows(rows)
    rows = history if a.mode == "history" else live
    if a.limit:
        rows = rows[: a.limit]
    msgs = build_messages(rows, a.invalid_rate, seed=1 if a.mode == "history" else 2)

    prod = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20})
    for i, (key, payload, ok) in enumerate(msgs, 1):
        if ok:  # horodatage au moment de l'envoi, comme un vrai capteur
            payload = json.dumps({**json.loads(payload), "event_time": datetime.now(timezone.utc).isoformat()})
        prod.produce(a.topic, key=key, value=payload)
        prod.poll(0)
        if a.mode == "stream":
            time.sleep(1 / a.rate)
        if i % 1000 == 0:
            print(f"{i}/{len(msgs)} envoyés", flush=True)
    prod.flush()
    bad = [k for k, _, ok in msgs if not ok]
    with open(f"/data/invalid_ids_{a.mode}.txt", "w") as f:
        f.write("\n".join(bad))
    print(f"Terminé : {len(msgs)} messages ({len(bad)} invalides) -> {a.topic}")


if __name__ == "__main__":
    main()
