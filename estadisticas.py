import sys
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient

client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0")
db = client["gymtracker"]

# Socio a analizar: python3 estadisticas.py "Lucía Barbero"
SOCIO = sys.argv[1] if len(sys.argv) > 1 else "Alex Hoffmann"
hace_30_dias = datetime.now(timezone.utc) - timedelta(days=30)

# Índice en el catálogo para que el $lookup (la "unión") sea rápido
db.exercises.create_index("id")


def mostrar(titulo, coleccion, pipeline, formato):
    print(f"\n=== {titulo} ===")
    resultados = list(coleccion.aggregate(pipeline))
    if not resultados:
        print("  (sin resultados)")
    for r in resultados:
        print("  " + formato(r))


# 1. RANKING: kilos totales de los últimos 30 días
mostrar("Ranking del mes (kg levantados)", db.workouts, [
    {"$match": {"date": {"$gte": hace_30_dias}}},
    {"$group": {"_id": "$user_name",
                "kg": {"$sum": "$total_kg"},
                "entrenos": {"$sum": 1}}},
    {"$sort": {"kg": -1}},
    {"$limit": 5},
], lambda r: f"{r['_id']:22} {r['kg']:>9,.0f} kg  ({r['entrenos']} entrenos)")

# 2. VOLUMEN SEMANAL de un socio, con barritas
mostrar(f"Volumen semanal de {SOCIO}", db.workouts, [
    {"$match": {"user_name": SOCIO}},
    {"$group": {"_id": {"$dateTrunc": {"date": "$date", "unit": "week",
                                       "startOfWeek": "monday"}},
                "kg": {"$sum": "$total_kg"},
                "entrenos": {"$sum": 1}}},
    {"$sort": {"_id": 1}},
], lambda r: f"semana del {r['_id']:%d/%m}  {r['kg']:>8,.0f} kg  {'█' * int(r['kg'] / 2000)}")

# 3. RÉCORDS PERSONALES: el mayor peso levantado en cada ejercicio
mostrar(f"Récords personales de {SOCIO}", db.workouts, [
    {"$match": {"user_name": SOCIO}},
    {"$unwind": "$exercises"},
    {"$unwind": "$exercises.sets"},
    {"$group": {"_id": "$exercises.name",
                "max_kg": {"$max": "$exercises.sets.kg"}}},
    {"$match": {"max_kg": {"$gt": 0}}},
    {"$sort": {"max_kg": -1}},
    {"$limit": 5},
], lambda r: f"{r['_id']:40} {r['max_kg']:>6} kg")

# 4. EJERCICIOS MÁS USADOS en todo el gimnasio
mostrar("Ejercicios más usados", db.workouts, [
    {"$unwind": "$exercises"},
    {"$group": {"_id": "$exercises.name", "veces": {"$sum": 1}}},
    {"$sort": {"veces": -1}},
    {"$limit": 5},
], lambda r: f"{r['_id']:40} {r['veces']:>5} veces")

# 5. COMPARATIVA POR TIPO de entrenamiento
mostrar("Media por tipo de entrenamiento", db.workouts, [
    {"$group": {"_id": "$type",
                "entrenos": {"$sum": 1},
                "minutos": {"$avg": "$duration_min"},
                "kcal": {"$avg": "$calories_kcal"},
                "esfuerzo": {"$avg": "$rpe"}}},
    {"$sort": {"entrenos": -1}},
], lambda r: f"{r['_id']:13} {r['entrenos']:>5} entrenos | {r['minutos']:4.0f} min | "
             f"{r['kcal']:4.0f} kcal | esfuerzo {r['esfuerzo']:.1f}")

# 6. MÚSCULOS MÁS TRABAJADOS: cruza entrenos con el catálogo ($lookup)
mostrar(f"Músculos más trabajados por {SOCIO}", db.workouts, [
    {"$match": {"user_name": SOCIO}},
    {"$unwind": "$exercises"},
    {"$lookup": {"from": "exercises",
                 "localField": "exercises.exercise_id",
                 "foreignField": "id",
                 "as": "ficha"}},
    {"$unwind": "$ficha"},
    {"$unwind": "$ficha.primaryMuscles"},
    {"$group": {"_id": "$ficha.primaryMuscles", "veces": {"$sum": 1}}},
    {"$sort": {"veces": -1}},
    {"$limit": 5},
], lambda r: f"{r['_id']:20} {r['veces']:>4} ejercicios")