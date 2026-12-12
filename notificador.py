import time
from bson import json_util
from confluent_kafka import Producer
from pymongo import MongoClient
from pymongo.errors import OperationFailure, PyMongoError

# 1. CONEXIONES
# MongoDB: las 3 copias. w=majority: un dato cuenta como guardado cuando lo tienen 2 de 3
client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0&w=majority")
db = client["gymtracker"]

# Kafka: el tablón de mensajes. Este programa es el PRODUCER (el que publica)
productor = Producer({
    "bootstrap.servers": "localhost:9092",
    "message.timeout.ms": 10000,    # si Kafka no confirma en 10 s, se da por fallido (y lo reintentamos)
})
TOPIC = "entrenos"

# Solo nos interesan los entrenos NUEVOS (inserciones), no los cambios ni los borrados
filtro = [{"$match": {"operationType": "insert"}}]


# 2. CONFIRMACIÓN DE KAFKA
fallo = False   # se pone a True si Kafka no confirma un mensaje


def confirmado(error, mensaje):
    """Kafka llama a esta función cuando confirma (o no) que ha guardado el mensaje."""
    global fallo
    if error:
        fallo = True
        print(f"   ❌ Kafka no lo ha guardado: {error}")
    else:
        print(f"   ✅ Publicado en '{mensaje.topic()}' · partición {mensaje.partition()} · offset {mensaje.offset()}")


# 3. POR DÓNDE NOS QUEDAMOS
# El resume_token marca el último entreno publicado. Lo guardamos en MongoDB para que,
# si el notificador se cierra, al volver publique también los entrenos que llegaron mientras estaba parado
estado = db.estado_notificador
guardado = estado.find_one({"_id": "change_stream"})
token = guardado["token"] if guardado else None


# 4. BUCLE PRINCIPAL: MongoDB avisa (change stream) -> lo publicamos en Kafka
if token:
    print("Notificador: retomando por donde se quedó... (Ctrl+C para parar)")
else:
    print("Notificador escuchando entrenos nuevos... (Ctrl+C para parar)")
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

                    if fallo:
                        # Kafka no lo tiene: NO avanzamos el punto guardado. Volvemos a empezar desde
                        # el último entreno confirmado, así este se reintenta y no se pierde
                        print("   Kafka no responde. Reintentando en 5 segundos...")
                        fallo = False
                        time.sleep(5)
                        break

                    token = stream.resume_token            # por dónde vamos, por si hay que reconectar
                    estado.update_one({"_id": "change_stream"},  # y lo apuntamos en MongoDB
                                      {"$set": {"token": token}}, upsert=True)
        except OperationFailure:
            # El punto guardado es demasiado antiguo y MongoDB ya no lo tiene: empezamos desde ahora
            print("No se puede retomar desde el punto guardado. Empezando desde ahora...")
            token = None
        except PyMongoError:
            print("Conexión con MongoDB perdida (¿elección de nuevo PRIMARY?). Reintentando...")
            time.sleep(1)
except KeyboardInterrupt:
    print("\nNotificador parado.")
