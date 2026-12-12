import time
from bson import json_util
from confluent_kafka import Producer
from pymongo import MongoClient
from pymongo.errors import PyMongoError

# 1. CONEXIONES
# MongoDB: las 3 copias. w=majority: un dato cuenta como guardado cuando lo tienen 2 de 3
client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0&w=majority")
db = client["gymtracker"]

# Kafka: el tablón de mensajes. Este programa es el PRODUCER (el que publica)
productor = Producer({"bootstrap.servers": "localhost:9092"})
TOPIC = "entrenos"

# Solo nos interesan los entrenos NUEVOS (inserciones), no los cambios ni los borrados
filtro = [{"$match": {"operationType": "insert"}}]


# 2. CONFIRMACIÓN DE KAFKA
def confirmado(error, mensaje):
    """Kafka llama a esta función cuando confirma (o no) que ha guardado el mensaje."""
    if error:
        print(f"   ❌ Kafka no lo ha guardado: {error}")
    else:
        print(f"   ✅ Publicado en '{mensaje.topic()}' · partición {mensaje.partition()} · offset {mensaje.offset()}")


# 3. BUCLE PRINCIPAL: MongoDB avisa (change stream) -> lo publicamos en Kafka
print("Notificador escuchando entrenos nuevos... (Ctrl+C para parar)")
token = None
try:
    while True:
        try:
            with db.workouts.watch(filtro, resume_after=token) as stream:
                for cambio in stream:
                    entreno = cambio["fullDocument"]
                    print(f"\n🏋️  {entreno['user_name']} ha registrado un entreno de {entreno['type']}")

                    productor.produce(
                        TOPIC,
                        key=str(entreno["user_id"]),       # la clave: mismo socio -> misma partición, en orden
                        value=json_util.dumps(entreno),    # el entreno entero, como texto JSON
                        callback=confirmado,
                    )
                    productor.flush()                      # espera a que Kafka confirme que lo tiene

                    token = stream.resume_token            # por dónde vamos, por si hay que reconectar
        except PyMongoError:
            print("Conexión con MongoDB perdida (¿elección de nuevo PRIMARY?). Reintentando...")
            time.sleep(1)
except KeyboardInterrupt:
    print("\nNotificador parado.")