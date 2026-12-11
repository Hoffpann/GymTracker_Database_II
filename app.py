from datetime import datetime, timedelta, timezone
from bson import ObjectId
from bson.errors import InvalidId
from flask import Flask, jsonify, request, send_from_directory
from pymongo import MongoClient
from pymongo.errors import PyMongoError

client = MongoClient(
    "mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0&w=majority",
    serverSelectionTimeoutMS=5000,      # durante un apagón no se queda colgado 30 s
)
db = client["gymtracker"]
db.sessions.create_index("user_id", unique=True)

app = Flask(__name__)


@app.errorhandler(PyMongoError)
def mongo_no_responde(e):
    return jsonify(error="reconectando"), 503


@app.route("/")
def inicio():
    return send_from_directory("static", "index.html")


@app.route("/api/socios")
def socios():
    return jsonify(sorted(u["name"] for u in db.users.find({}, {"name": 1})))


@app.route("/api/login", methods=["POST"])
def login():
    nombre = (request.get_json(silent=True) or {}).get("name", "").strip()
    socio = db.users.find_one({"name": nombre})
    if not socio:
        return jsonify(error="No existe ese socio"), 404
    return jsonify(id=str(socio["_id"]), name=socio["name"])


@app.route("/api/notificaciones")
def notificaciones():
    try:
        uid = ObjectId(request.args.get("user_id", ""))
    except InvalidId:
        return jsonify(error="user_id no válido"), 400

    # Cada consulta marca al socio como "conectado" (así lo elige el simulador)
    db.sessions.update_one({"user_id": uid},
                           {"$set": {"last_seen": datetime.now(timezone.utc)}},
                           upsert=True)

    lista = db.notifications.find({"user_id": uid, "tipo": "entreno"}).sort("date", -1).limit(20)
    primario = client.primary           # (host, puerto) del PRIMARY actual
    return jsonify(
        primary=f"{primario[0]}:{primario[1]}" if primario else None,
        avisos=[{"id": str(n["_id"]), "mensaje": n["mensaje"],
                 "date": n["date"].isoformat() + "Z"} for n in lista],
    )

# Tipos de entreno que ofrece la web y los músculos de cada uno (los mismos que en simulador.py)
TIPOS_FUERZA = {
    "empuje":   ["chest", "shoulders", "triceps"],
    "tiron":    ["lats", "middle back", "biceps"],
    "pierna":   ["quadriceps", "hamstrings", "glutes", "calves"],
    "torso":    ["chest", "lats", "shoulders", "middle back"],
    "brazos":   ["biceps", "triceps", "forearms"],
    "fullbody": ["quadriceps", "chest", "lats", "shoulders", "abdominals"],
}
MAX_SERIES, MAX_REPS, MAX_KG = 5, 20, 150


@app.route("/api/tipos")
def tipos():
    return jsonify(list(TIPOS_FUERZA))


@app.route("/api/ejercicios")
def ejercicios():
    musculos = TIPOS_FUERZA.get(request.args.get("tipo", ""))
    if not musculos:
        return jsonify(error="Tipo no válido"), 400
    lista = db.exercises.find(
        {"category": "strength",
         "equipment": {"$nin": [None, "body only"]},     # solo ejercicios con peso
         "primaryMuscles": {"$in": musculos}},
        {"id": 1, "name": 1},
    ).sort("name", 1)
    return jsonify([{"id": e["id"], "name": e["name"]} for e in lista])


@app.route("/api/entreno", methods=["POST"])
def guardar_entreno():
    d = request.get_json(silent=True) or {}

    # 1. Los datos tienen que existir y ser del tipo correcto
    try:
        uid = ObjectId(d.get("user_id", ""))
        series = int(d.get("series"))
        reps = int(d.get("reps"))
        kg = float(d.get("kg"))
    except (InvalidId, TypeError, ValueError):
        return jsonify(error="Datos incompletos o incorrectos"), 400

    tipo = d.get("tipo")
    ejercicio_id = d.get("exercise_id")
    # Tienen que ser texto simple: si llegara un objeto, podría colarse una consulta maliciosa
    if tipo not in TIPOS_FUERZA or not isinstance(ejercicio_id, str):
        return jsonify(error="Tipo o ejercicio no válido"), 400

    # 2. Los números tienen que estar dentro de los rangos que ofrece la web
    if not (1 <= series <= MAX_SERIES and 1 <= reps <= MAX_REPS
            and 2.5 <= kg <= MAX_KG and kg % 2.5 == 0):
        return jsonify(error="Valores fuera de rango"), 400

    # 3. El socio y el ejercicio tienen que existir de verdad
    socio = db.users.find_one({"_id": uid})
    ejercicio = db.exercises.find_one({"id": ejercicio_id, "category": "strength",
                                       "primaryMuscles": {"$in": TIPOS_FUERZA[tipo]}})
    if not socio or not ejercicio:
        return jsonify(error="Socio o ejercicio no encontrado"), 404

    # 4. Anti-spam: un entreno cada 5 segundos por persona
    ahora = datetime.now(timezone.utc)
    if db.workouts.find_one({"user_id": uid, "manual": True,
                             "date": {"$gte": ahora - timedelta(seconds=5)}}):
        return jsonify(error="Espera unos segundos"), 429

    db.workouts.insert_one({
        "user_id": uid,
        "user_name": socio["name"],
        "date": ahora,
        "type": tipo,
        "mode": "fuerza",
        "exercises": [{"exercise_id": ejercicio["id"], "name": ejercicio["name"],
                       "sets": [{"reps": reps, "kg": kg} for _ in range(series)]}],
        "total_kg": series * reps * kg,
        "manual": True,          # marca: registrado desde la web, no por el simulador
    })
    return jsonify(ok=True)

@app.route("/proyector")
def proyector():
    return send_from_directory("static", "proyector.html")


@app.route("/api/feed")
def feed():
    # Últimos 8 avisos de TODOS los socios (los crea el notificador)
    avisos = list(db.notifications.find({"tipo": "entreno"}).sort("date", -1).limit(8))
    ids = [a["workout_id"] for a in avisos]
    entrenos = {w["_id"]: w for w in db.workouts.find({"_id": {"$in": ids}})}

    items = []
    for a in avisos:
        w = entrenos.get(a["workout_id"])
        if not w:
            continue
        ej = w["exercises"][0] if w["exercises"] else {}
        series = ej.get("sets") or []
        detalle = f"{len(series)} sets of {series[0]['reps']} x {series[0]['kg']:g} kg" if series else ""
        items.append({
            "id": str(a["_id"]),
            "nombre": w["user_name"],
            "tipo": w["type"],
            "ejercicio": ej.get("name", ""),
            "detalle": detalle,
            "total_kg": w.get("total_kg", 0),
            "origen": "web" if w.get("manual") else "simulador",
            "date": w["date"].isoformat() + "Z",
        })

    primario = client.primary
    return jsonify(primary=f"{primario[0]}:{primario[1]}" if primario else None, items=items)

@app.route("/api/stats")
def stats():
    try:
        uid = ObjectId(request.args.get("user_id", ""))
    except InvalidId:
        return jsonify(error="invalid user_id"), 400

    # 1. Resumen general
    r = list(db.workouts.aggregate([
        {"$match": {"user_id": uid}},
        {"$group": {"_id": None,
                    "workouts": {"$sum": 1},
                    "kg": {"$sum": "$total_kg"},
                    "minutes": {"$avg": "$duration_min"}}},
    ]))
    resumen = r[0] if r else {"workouts": 0, "kg": 0, "minutes": None}

    # 2. Pesos habituales: media de kg y reps por ejercicio, los 6 más usados
    pesos = list(db.workouts.aggregate([
        {"$match": {"user_id": uid}},
        {"$unwind": "$exercises"},
        {"$unwind": "$exercises.sets"},
        {"$match": {"exercises.sets.kg": {"$gt": 0}}},
        {"$group": {"_id": "$exercises.name",
                    "avg_kg": {"$avg": "$exercises.sets.kg"},
                    "avg_reps": {"$avg": "$exercises.sets.reps"},
                    "sets": {"$sum": 1}}},
        {"$sort": {"sets": -1}},
        {"$limit": 6},
    ]))

    # 3. Volumen semanal de las últimas 8 semanas
    desde = datetime.now(timezone.utc) - timedelta(weeks=8)
    semanas = list(db.workouts.aggregate([
        {"$match": {"user_id": uid, "date": {"$gte": desde}}},
        {"$group": {"_id": {"$dateTrunc": {"date": "$date", "unit": "week",
                                           "startOfWeek": "monday"}},
                    "kg": {"$sum": "$total_kg"},
                    "workouts": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ]))

    # 4. Reparto por tipo de entreno
    tipos = list(db.workouts.aggregate([
        {"$match": {"user_id": uid}},
        {"$group": {"_id": "$type", "n": {"$sum": 1}}},
        {"$sort": {"n": -1}},
    ]))

    return jsonify(
        workouts=resumen["workouts"],
        kg=round(resumen["kg"]),
        minutes=round(resumen["minutes"]) if resumen["minutes"] else None,
        weights=[{"name": p["_id"], "avg_kg": round(p["avg_kg"], 1),
                  "avg_reps": round(p["avg_reps"], 1), "sets": p["sets"]} for p in pesos],
        weeks=[{"week": s["_id"].strftime("%d/%m"), "kg": round(s["kg"]),
                "workouts": s["workouts"]} for s in semanas],
        types=[{"type": t["_id"], "n": t["n"]} for t in tipos],
    )


if __name__ == "__main__":
    # 0.0.0.0 = accesible desde otros dispositivos de la red.
    # Puerto 5001 porque en Mac el 5000 suele estar ocupado por AirPlay.
    app.run(host="0.0.0.0", port=5001)