"""Crée le notebook Zeppelin de visualisation des prédictions et l'exécute.

python zeppelin/create_note.py [--zeppelin http://localhost:8081]
"""
import argparse
import json
import time
import urllib.request

NAME = "AI4I - Prédictions temps réel"

LOAD = """%spark
spark.read.parquet("/data/predictions").dropDuplicates("event_id").createOrReplaceTempView("predictions")
spark.read.option("multiLine", "true").json("/models/metrics.json").createOrReplaceTempView("metrics_raw")
println(s"${spark.table("predictions").count} prédictions chargées")"""

PARAGRAPHS = [
    ("Architecture", """%md
## Maintenance prédictive AI4I 2020 : Kafka → NiFi → HBase / Spark Streaming → Zeppelin
`producer` → Kafka **sensors-raw** → NiFi (**ConsumeKafka** → **ValidateRecord**) → valides : **HBase** `sensor_history` + Kafka **sensors-valid** ; invalides : Kafka **sensors-invalid**.
Spark ML entraîne 4 modèles sur l'historique HBase, garde le meilleur ; Spark Structured Streaming prédit sur **sensors-valid** → parquet `/data/predictions`.
*Relancer le paragraphe « Chargement » pour rafraîchir les données.*""", None),
    ("Chargement", LOAD, None),
    ("Comparaison des modèles (jeu de test)", """%spark.sql
SELECT m.name AS modele, round(m.r.auc_pr, 3) AS auc_pr, round(m.r.auc_roc, 3) AS auc_roc,
       round(m.r.precision, 3) AS precision, round(m.r.recall, 3) AS recall, round(m.r.f1, 3) AS f1,
       IF(m.name = best, 'MEILLEUR', '') AS choix
FROM (SELECT best, stack(4, 'LogisticRegression', results.LogisticRegression, 'DecisionTree', results.DecisionTree,
                         'RandomForest', results.RandomForest, 'GBT', results.GBT) AS (name, r) FROM metrics_raw) m
ORDER BY auc_pr DESC""", None),
    ("Indicateurs du flux", """%spark.sql
SELECT count(*) AS evenements, sum(machine_failure) AS pannes_reelles, sum(prediction) AS pannes_predites,
       sum(IF(prediction = 1 AND machine_failure = 1, 1, 0)) AS vrais_positifs,
       round(avg(IF(prediction = machine_failure, 1.0, 0.0)), 4) AS accuracy,
       round(sum(IF(prediction = 1 AND machine_failure = 1, 1, 0)) / sum(prediction), 3) AS precision,
       round(sum(IF(prediction = 1 AND machine_failure = 1, 1, 0)) / sum(machine_failure), 3) AS recall
FROM predictions""", None),
    ("Matrice de confusion", """%spark.sql
SELECT concat('réel=', machine_failure) AS reel, sum(IF(prediction = 0, 1, 0)) AS predit_0, sum(IF(prediction = 1, 1, 0)) AS predit_1
FROM predictions GROUP BY machine_failure ORDER BY reel""", None),
    ("Débit du flux et pannes détectées (fenêtres de 10 s, heure de traitement Spark)", """%spark.sql
SELECT date_format(window(processed_at, '10 seconds').start, 'HH:mm:ss') AS fenetre, count(*) AS evenements,
       sum(machine_failure) AS pannes_reelles, sum(prediction) AS pannes_predites
FROM predictions GROUP BY window(processed_at, '10 seconds') ORDER BY fenetre""",
     ("multiBarChart", [("fenetre", 0)], [], [("evenements", 1), ("pannes_reelles", 2), ("pannes_predites", 3)])),
    ("Probabilité moyenne de panne par type de machine", """%spark.sql
SELECT type, round(avg(failure_proba), 4) AS proba_moyenne, sum(prediction) AS pannes_predites, count(*) AS n
FROM predictions GROUP BY type ORDER BY type""", ("multiBarChart", [("type", 0)], [], [("proba_moyenne", 1)])),
    ("Couple vs vitesse de rotation (couleur = prédiction)", """%spark.sql
SELECT rotational_speed, torque, prediction FROM predictions ORDER BY prediction DESC LIMIT 1000""",
     ("scatterChart", [("rotational_speed", 0)], [("prediction", 2)], [("torque", 1)])),
    ("Événements les plus à risque", """%spark.sql
SELECT event_id, type, air_temperature, process_temperature, rotational_speed, torque, tool_wear,
       round(failure_proba, 3) AS proba, prediction, machine_failure AS reel
FROM predictions ORDER BY failure_proba DESC LIMIT 25""", None),
]


def graph(chart):
    """chart = None (tableau) ou (mode, clés, groupes, valeurs) ; colonnes = (nom, position) -> config de résultat Zeppelin."""
    if not chart:
        return {}
    mode, keys, groups, values = chart
    col = lambda cols, aggr=None: [{"name": n, "index": i, **({"aggr": aggr} if aggr else {})} for n, i in cols]
    g = {"mode": mode, "keys": col(keys), "groups": col(groups), "values": col(values, "sum")}
    if mode == "scatterChart":  # le nuage de points lit ses axes dans un bloc séparé
        g["setting"] = {"scatterChart": {"xAxis": col(keys)[0], "yAxis": col(values)[0], "group": col(groups)[0]}}
    return {"results": {"0": {"graph": g}}}


def call(base, method, path, body=None):
    req = urllib.request.Request(base + path, method=method, headers={"Content-Type": "application/json"},
                                 data=json.dumps(body).encode() if body is not None else None)
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.loads(r.read() or b"{}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--zeppelin", default="http://localhost:8081")
    base = p.parse_args().zeppelin + "/api"

    for n in call(base, "GET", "/notebook")["body"]:
        if n["path"].strip("/") == NAME:
            call(base, "DELETE", f"/notebook/{n['id']}")
    paragraphs = [{"title": t, "text": txt, "config": {"title": True, **graph(chart)}} for t, txt, chart in PARAGRAPHS]
    note = call(base, "POST", "/notebook", {"name": NAME, "paragraphs": paragraphs})["body"]
    print("Note créée :", note)

    # exécution synchrone paragraphe par paragraphe pour remonter les erreurs
    for par in call(base, "GET", f"/notebook/{note}")["body"]["paragraphs"]:
        res = call(base, "POST", f"/notebook/run/{note}/{par['id']}")
        status = res.get("body", {}).get("code", res.get("status"))
        msg = "".join(m.get("data", "") for m in res.get("body", {}).get("msg", []))
        print(f"  {par.get('title', '')[:50]:50s} {status}  {msg[:120] if status != 'SUCCESS' else ''}")
    print(f"Ouvrir : http://localhost:8081/#/notebook/{note}")


if __name__ == "__main__":
    main()
