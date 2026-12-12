from bson import json_util
from confluent_kafka import Consumer
from pymongo import MongoClient

# 1. CONEXIONES
# MongoDB: guardamos el mejor peso de cada socio en cada ejercicio (colección "records")
client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0&w=majority")
db = client["gymtracker"]
db.records.create_index([("user_id", 1), ("exercise_id", 1)], unique=True)   # un récord por socio y ejercicio

# Kafka: otro CONSUMER del MISMO topic, con su propio nombre de grupo.
# Como el grupo es distinto de "avisos", recibe TODOS los mensajes, sin quitárselos a avisos.py
consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "records",
    "auto.offset.reset": "earliest",
})
consumidor.subscribe(["entrenos"])


# 2. COMPROBAR LOS RÉCORDS DE UN ENTRENO
def revisar(entreno):
    for ejercicio in entreno["exercises"]:
        series = ejercicio.get("sets")
        if not isinstance(series, list):         # cardio, HIIT y estiramientos no tienen series con kilos
            continue
        kg = max((s["kg"] for s in series), default=0)
        if kg <= 0:                              # ejercicios con el peso del cuerpo (0 kg)
            continue

        anterior = db.records.find_one({"user_id": entreno["user_id"],
                                        "exercise_id": ejercicio["exercise_id"]})
        if anterior is None:
            # Primera vez que hace este ejercicio: su marca inicial
            db.records.insert_one({
                "user_id": entreno["user_id"],
                "user_name": entreno["user_name"],
                "exercise_id": ejercicio["exercise_id"],
                "exercise_name": ejercicio["name"],
                "max_kg": kg,
                "date": entreno["date"],
            })
        elif kg > anterior["max_kg"]:
            # Ha levantado más que nunca: nuevo récord
            db.records.update_one({"_id": anterior["_id"]},
                                  {"$set": {"max_kg": kg, "date": entreno["date"]}})
            print(f"🏆 ¡Récord! {entreno['user_name']} · {ejercicio['name']}: "
                  f"{anterior['max_kg']:g} kg → {kg:g} kg")


# 3. BUCLE PRINCIPAL: leer el tablón y revisar cada entreno
print("Records esperando mensajes de Kafka... (Ctrl+C para parar)")
try:
    while True:
        mensaje = consumidor.poll(1.0)
        if mensaje is None:
            continue
        if mensaje.error():
            print(f"Error de Kafka: {mensaje.error()}")
            continue
        revisar(json_util.loads(mensaje.value()))
except KeyboardInterrupt:
    pass
finally:
    consumidor.close()
    print("\nRecords parado.")