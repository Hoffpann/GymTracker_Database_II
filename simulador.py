import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient
from pymongo.errors import PyMongoError

# w=majority: cada entreno se da por guardado cuando lo tienen al menos 2 de las 3 copias
client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0&w=majority")
db = client["gymtracker"]

# ---------------------------------------------------------------
# 1. DATOS DE PARTIDA (se cargan una vez en memoria)
# ---------------------------------------------------------------
socios = list(db.users.find())
catalogo = list(db.exercises.find(
    {}, {"id": 1, "name": 1, "category": 1, "level": 1, "equipment": 1, "primaryMuscles": 1}
))

# El catálogo llama "expert" al nivel más alto; nuestros socios lo llaman "advanced"
NIVELES_PERMITIDOS = {
    "beginner":     ["beginner"],
    "intermediate": ["beginner", "intermediate"],
    "advanced":     ["beginner", "intermediate", "expert"],
}

def buscar(categorias, musculos, socio):
    """Ejercicios del catálogo de esas categorías y músculos, aptos para el nivel del socio."""
    permitidos = NIVELES_PERMITIDOS[socio["level"]]
    return [
        e for e in catalogo
        if e.get("category") in categorias
        and e.get("level") in permitidos
        and (musculos is None or any(m in e.get("primaryMuscles", []) for m in musculos))
    ]

# ---------------------------------------------------------------
# 2. TIPOS DE ENTRENAMIENTO
#    modo     = forma del registro (fuerza, cardio, hiit, estiramiento)
#    factor   = qué fracción del peso base del socio usa (piernas más, brazos menos)
#    minutos  = duración posible; kcal_min = calorías por minuto
# ---------------------------------------------------------------
TIPOS = {
    "empuje":   {"modo": "fuerza", "musculos": ["chest", "shoulders", "triceps"],
                 "n": 4, "factor": 1.0, "minutos": (50, 75), "kcal_min": (5, 8)},
    "tiron":    {"modo": "fuerza", "musculos": ["lats", "middle back", "biceps"],
                 "n": 4, "factor": 0.9, "minutos": (50, 75), "kcal_min": (5, 8)},
    "pierna":   {"modo": "fuerza", "musculos": ["quadriceps", "hamstrings", "glutes", "calves"],
                 "n": 4, "factor": 1.3, "minutos": (55, 80), "kcal_min": (6, 9)},
    "torso":    {"modo": "fuerza", "musculos": ["chest", "lats", "shoulders", "middle back"],
                 "n": 5, "factor": 1.0, "minutos": (60, 80), "kcal_min": (5, 8)},
    "brazos":   {"modo": "fuerza", "musculos": ["biceps", "triceps", "forearms"],
                 "n": 5, "factor": 0.4, "minutos": (35, 50), "kcal_min": (4, 6)},
    "fullbody": {"modo": "fuerza", "musculos": ["quadriceps", "chest", "lats", "shoulders", "abdominals"],
                 "uno_por_musculo": True, "factor": 0.8, "minutos": (50, 70), "kcal_min": (6, 9)},
    "core":     {"modo": "fuerza", "musculos": ["abdominals", "lower back"],
                 "n": 5, "factor": 0, "estilo": (3, 15, 25), "minutos": (20, 30), "kcal_min": (4, 6)},
    "cardio":       {"modo": "cardio",       "kcal_min": (8, 12)},
    "hiit":         {"modo": "hiit",         "minutos": (20, 35), "kcal_min": (10, 14)},
    "estiramiento": {"modo": "estiramiento", "minutos": (15, 30), "kcal_min": (2, 3)},
}

# Qué tipos prefiere cada objetivo (más número = lo hace más a menudo)
PREFERENCIAS = {
    "fuerza":      {"empuje": 3, "tiron": 3, "pierna": 3, "fullbody": 2, "core": 1, "estiramiento": 1, "cardio": 1},
    "hipertrofia": {"empuje": 3, "tiron": 3, "pierna": 3, "torso": 2, "brazos": 2, "core": 1, "estiramiento": 1},
    "cardio":      {"cardio": 4, "hiit": 3, "core": 2, "estiramiento": 2, "fullbody": 1, "pierna": 1},
}

# Series y repeticiones según objetivo: (series, reps mínimas, reps máximas)
ESTILO = {
    "fuerza":      (4, 3, 5),
    "hipertrofia": (3, 8, 12),
    "cardio":      (2, 12, 15),
}

# ---------------------------------------------------------------
# 3. MEMORIA DE PESOS (para que los socios progresen)
# ---------------------------------------------------------------
pesos = {}

def peso_para(socio, ejercicio, factor):
    # Ejercicios sin material (flexiones, abdominales...) usan el peso del cuerpo: 0 kg
    if factor == 0 or ejercicio.get("equipment") in (None, "body only"):
        return 0
    clave = (socio["_id"], ejercicio["id"])
    if clave not in pesos:
        base = socio["base_kg"] * factor + random.randint(-5, 5)
        pesos[clave] = max(2.5, round(base / 2.5) * 2.5)   # múltiplos de 2.5 kg, como las pesas
    elif random.random() < 0.3:                             # 30% de las veces sube 2.5 kg
        pesos[clave] += 2.5
    return pesos[clave]

# ---------------------------------------------------------------
# 4. UNA FUNCIÓN POR MODO: cada una crea un tipo de registro distinto
# ---------------------------------------------------------------
def hacer_fuerza(socio, tipo):
    n_series, rmin, rmax = tipo.get("estilo") or ESTILO[socio["goal"]]

    if tipo.get("uno_por_musculo"):          # fullbody: un ejercicio de cada músculo
        elegidos = []
        for m in tipo["musculos"]:
            candidatos = buscar(["strength"], [m], socio)
            if candidatos:
                elegidos.append(random.choice(candidatos))
    else:
        candidatos = buscar(["strength"], tipo["musculos"], socio)
        elegidos = random.sample(candidatos, min(tipo["n"], len(candidatos)))

    ejercicios, volumen = [], 0
    for e in elegidos:
        kg = peso_para(socio, e, tipo["factor"])
        series = []
        for _ in range(n_series):
            reps = random.randint(rmin, rmax)
            series.append({"reps": reps, "kg": kg})
            volumen += reps * kg
        ejercicios.append({"exercise_id": e["id"], "name": e["name"], "sets": series})
    return ejercicios, volumen

def hacer_cardio(socio, tipo):
    candidatos = buscar(["cardio"], None, socio)
    ejercicios = []
    for e in random.sample(candidatos, min(random.randint(1, 2), len(candidatos))):
        minutos = random.randint(15, 50)
        ejercicios.append({
            "exercise_id": e["id"], "name": e["name"],
            "distance_km": round(minutos * random.uniform(0.12, 0.2), 1),
            "minutes": minutos,
            "avg_bpm": random.randint(125, 170),
        })
    return ejercicios, 0

def hacer_hiit(socio, tipo):
    candidatos = buscar(["plyometrics", "cardio"], None, socio)
    ejercicios = []
    for e in random.sample(candidatos, min(4, len(candidatos))):
        ejercicios.append({
            "exercise_id": e["id"], "name": e["name"],
            "rounds": random.randint(4, 8),
            "work_sec": random.choice([30, 40, 45]),
            "rest_sec": random.choice([15, 20]),
        })
    return ejercicios, 0

def hacer_estiramiento(socio, tipo):
    candidatos = buscar(["stretching"], None, socio)
    ejercicios = []
    for e in random.sample(candidatos, min(5, len(candidatos))):
        ejercicios.append({
            "exercise_id": e["id"], "name": e["name"],
            "hold_sec": random.choice([20, 30, 40]),
            "sets": 2,
        })
    return ejercicios, 0

MODOS = {
    "fuerza": hacer_fuerza,
    "cardio": hacer_cardio,
    "hiit": hacer_hiit,
    "estiramiento": hacer_estiramiento,
}

# ---------------------------------------------------------------
# 5. CREAR UN ENTRENO COMPLETO
#    "fecha" es opcional: el generador de historial la usará para fechas pasadas
# ---------------------------------------------------------------
def crear_entreno(socio, fecha=None):
    preferencias = PREFERENCIAS[socio["goal"]]
    for _ in range(5):   # si un tipo se queda sin ejercicios, prueba con otro
        nombre = random.choices(list(preferencias), weights=list(preferencias.values()))[0]
        tipo = TIPOS[nombre]
        ejercicios, volumen = MODOS[tipo["modo"]](socio, tipo)
        if ejercicios:
            break
    else:
        return None

    if tipo["modo"] == "cardio":
        duracion = sum(e["minutes"] for e in ejercicios)
    else:
        duracion = random.randint(*tipo["minutos"])

    return {
        "user_id": socio["_id"],
        "user_name": socio["name"],
        "date": fecha or datetime.now(timezone.utc),
        "type": nombre,
        "mode": tipo["modo"],
        "exercises": ejercicios,
        "total_kg": volumen,
        "duration_min": duracion,
        "calories_kcal": round(duracion * random.uniform(*tipo["kcal_min"])),
        "rpe": random.randint(5, 9),   # esfuerzo percibido, de 1 a 10
    }

# ---------------------------------------------------------------
# 6. BUCLE PRINCIPAL (solo se ejecuta si lanzas este archivo directamente)
# ---------------------------------------------------------------
def argumento(nombre, tipo, defecto=None):
    return tipo(sys.argv[sys.argv.index(nombre) + 1]) if nombre in sys.argv else defecto


def elegir_socio():
    """Con --conectados, elige entre quienes tienen la página abierta (últimos 2 min)."""
    if "--conectados" in sys.argv:
        desde = datetime.now(timezone.utc) - timedelta(minutes=2)
        ids = db.sessions.distinct("user_id", {"last_seen": {"$gte": desde}})
        activos = [s for s in socios if s["_id"] in ids]
        if activos:
            return random.choice(activos)
    return random.choice(socios)


if __name__ == "__main__":
    maximo = argumento("--max", int)      # se para solo tras N entrenos
    cada = argumento("--cada", float)     # segundos entre entrenos (sin esto: 1-3 s)
    creados = 0

    print("Simulador en marcha. Pulsa Ctrl+C para parar.")
    try:
        while maximo is None or creados < maximo:
            try:
                socio = elegir_socio()
                entreno = crear_entreno(socio)
                if entreno is None:
                    print("No se pudo crear un entreno, reintentando...")
                    continue
                db.workouts.insert_one(entreno)
                creados += 1
                print(f"{socio['name']:20} -> {entreno['type']:12} | "
                      f"{len(entreno['exercises'])} ejercicios | "
                      f"{entreno['duration_min']:3} min | {entreno['total_kg']:6.0f} kg")
            except PyMongoError:
                print("MongoDB no responde (¿elección de nuevo PRIMARY?). Reintentando...")
                time.sleep(1)
            time.sleep(cada if cada else random.uniform(1, 3))
    except KeyboardInterrupt:
        pass
    print(f"\nSimulador parado. Entrenos creados: {creados}")