from bson import json_util
from confluent_kafka import Consumer
from pymongo import MongoClient

# 1. CONEXIONES
# MongoDB: aquí guardamos los avisos que luego enseña el proyector
client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0&w=majority")
db = client["gymtracker"]
db.notifications.create_index([("user_id", 1), ("date", -1)])

# Kafka: este programa es un CONSUMER (el que lee el tablón)
consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "avisos",               # el nombre de este lector: Kafka recuerda por dónde va
    "auto.offset.reset": "earliest",    # la primera vez, empieza por el primer mensaje del tablón
})
consumidor.subscribe(["entrenos"])


# 2. EL TEXTO DEL AVISO (igual que hacía antes notificador.py)
def mensaje_de(e):
    nombres = ", ".join(x["name"] for x in e["exercises"][:2])
    texto = f"Tu personaje {e['user_name']} ha hecho un entreno de {e['type']}: {nombres}"
    if e.get("duration_min"):
        texto += f", {e['duration_min']} min"
    if e.get("total_kg", 0) > 0:
        texto += f", {e['total_kg']:,.0f} kg levantados"
    return texto


def mostrar(e):
    """Lo que sale en la terminal."""
    origen = "desde la web" if e.get("manual") else "simulador"
    print(f"\n🏋️  {e['user_name']} ha registrado un entreno de {e['type']} ({origen})")
    for x in e["exercises"]:
        series = x.get("sets")
        if isinstance(series, list) and series:     # en estiramientos "sets" es un número, no una lista
            s = series[0]
            print(f"     {x['name']}: {len(series)} series de {s['reps']} x {s['kg']:g} kg")
        else:
            print(f"     {x['name']}")


# 3. BUCLE PRINCIPAL: leer el tablón y escribir cada aviso en MongoDB
print("Avisos esperando mensajes de Kafka... (Ctrl+C para parar)")
try:
    while True:
        mensaje = consumidor.poll(1.0)          # mira el tablón; si no hay nada en 1 segundo, vuelve a mirar
        if mensaje is None:
            continue
        if mensaje.error():
            print(f"Error de Kafka: {mensaje.error()}")
            continue

        entreno = json_util.loads(mensaje.value())   # el texto JSON vuelve a ser un entreno
        mostrar(entreno)
        print(f"     (leído de la partición {mensaje.partition()}, offset {mensaje.offset()})")

        # Un aviso por entreno. Si el mismo mensaje llegara dos veces, no se duplica:
        # solo se crea si todavía no existe un aviso con ese workout_id
        # (el workout_id lo pone la propia búsqueda al crear el aviso)
        db.notifications.update_one(
            {"workout_id": entreno["_id"]},
            {"$setOnInsert": {
                "tipo": "entreno",
                "user_id": entreno["user_id"],
                "user_name": entreno["user_name"],
                "mensaje": mensaje_de(entreno),
                "date": entreno["date"],
            }},
            upsert=True,
        )
except KeyboardInterrupt:
    pass
finally:
    consumidor.close()                          # avisa a Kafka de que este lector se va
    print("\nAvisos parado.")