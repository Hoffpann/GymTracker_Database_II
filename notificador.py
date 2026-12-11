import time
from pymongo import MongoClient
from pymongo.errors import PyMongoError

client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0&w=majority")
db = client["gymtracker"]

db.notifications.create_index([("user_id", 1), ("date", -1)])


def mensaje_de(e):
    nombres = ", ".join(x["name"] for x in e["exercises"][:2])
    texto = f"Tu personaje {e['user_name']} ha hecho un entreno de {e['type']}: {nombres}"
    if e.get("duration_min"):
        texto += f", {e['duration_min']} min"
    if e.get("total_kg", 0) > 0:
        texto += f", {e['total_kg']:,.0f} kg levantados"
    return texto


def mostrar(e):
    """Lo que sale en el proyector."""
    origen = "desde la web" if e.get("manual") else "simulador"
    print(f"\n🏋️  {e['user_name']} ha registrado un entreno de {e['type']} ({origen})")
    for x in e["exercises"]:
        if x.get("sets"):
            s = x["sets"][0]
            print(f"     {x['name']}: {len(x['sets'])} series de {s['reps']} x {s['kg']:g} kg")
        else:
            print(f"     {x['name']}")


filtro = [{"$match": {"operationType": "insert"}}]   # solo entrenos nuevos

print("Notificador escuchando entrenos nuevos... (Ctrl+C para parar)")
token = None
try:
    while True:
        try:
            with db.workouts.watch(filtro, resume_after=token) as stream:
                for cambio in stream:
                    e = cambio["fullDocument"]
                    mostrar(e)
                    db.notifications.insert_one({
                        "tipo": "entreno",
                        "user_id": e["user_id"],
                        "user_name": e["user_name"],
                        "workout_id": e["_id"],
                        "mensaje": mensaje_de(e),
                        "date": e["date"],
                    })
                    token = stream.resume_token
        except PyMongoError:
            print("Conexión perdida (¿elección de nuevo PRIMARY?). Reintentando...")
            time.sleep(1)
except KeyboardInterrupt:
    print("\nNotificador parado.")