"""Consultas para comprobar que el pipeline funciona y ver los resultados.

Uso:
    python consultas.py                  -> todas las consultas
    python consultas.py "Sara Moreno"    -> además, los récords de ese socio
"""
import sys
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient

# tz_aware=True: las fechas vuelven con zona horaria, así podemos enseñarlas en la hora local
client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0", tz_aware=True)
db = client["gymtracker"]
ahora = datetime.now(timezone.utc)


def hora(fecha):
    return fecha.astimezone().strftime("%H:%M:%S")


# ---------------------------------------------------------------
# 1. ¿HA LLEGADO TODO? Entrenos de la última hora y cuántos tienen ya su aviso
#    (el aviso solo existe si el entreno ha pasado por Kafka y avisos.py lo ha procesado)
# ---------------------------------------------------------------
print("\n1. ENTRENOS DE LA ÚLTIMA HORA QUE HAN PASADO POR KAFKA")
resultado = list(db.workouts.aggregate([
    {"$match": {"date": {"$gte": ahora - timedelta(hours=1)}}},
    {"$lookup": {"from": "notifications", "localField": "_id",
                 "foreignField": "workout_id", "as": "aviso"}},
    {"$group": {"_id": None,
                "entrenos": {"$sum": 1},
                "con_aviso": {"$sum": {"$cond": [{"$gt": [{"$size": "$aviso"}, 0]}, 1, 0]}}}},
]))
if resultado:
    r = resultado[0]
    print(f"   Entrenos guardados: {r['entrenos']}  ·  con aviso: {r['con_aviso']}  ·  "
          f"pendientes: {r['entrenos'] - r['con_aviso']}")
else:
    print("   No hay entrenos en la última hora (arranca el simulador).")


# ---------------------------------------------------------------
# 2. RITMO DE INGESTA: entrenos por minuto en los últimos 10 minutos
# ---------------------------------------------------------------
print("\n2. RITMO DE INGESTA (entrenos por minuto, últimos 10 min)")
por_minuto = list(db.workouts.aggregate([
    {"$match": {"date": {"$gte": ahora - timedelta(minutes=10)}}},
    {"$group": {"_id": {"$dateTrunc": {"date": "$date", "unit": "minute"}},
                "entrenos": {"$sum": 1}}},
    {"$sort": {"_id": 1}},
]))
for m in por_minuto:
    print(f"   {hora(m['_id'])[:5]}  {'█' * m['entrenos']} {m['entrenos']}")
if por_minuto:
    total = sum(m["entrenos"] for m in por_minuto)
    print(f"   Media: {total / len(por_minuto):.1f} entrenos/minuto")
else:
    print("   Sin entrenos en los últimos 10 minutos.")


# ---------------------------------------------------------------
# 3. RANKING DEL GIMNASIO: los 10 pesos más altos (colección records, la rellena records.py)
# ---------------------------------------------------------------
print("\n3. RANKING: LOS 10 PESOS MÁS ALTOS DEL GIMNASIO")
for i, r in enumerate(db.records.find().sort("max_kg", -1).limit(10), start=1):
    print(f"   {i:2}. {r['user_name']:18} {r['max_kg']:6g} kg  {r['exercise_name']}")


# ---------------------------------------------------------------
# 4. ÚLTIMOS AVISOS (colección notifications, la rellena avisos.py)
# ---------------------------------------------------------------
print("\n4. ÚLTIMOS 5 AVISOS")
for a in db.notifications.find({"workout_id": {"$exists": True}}).sort("date", -1).limit(5):
    print(f"   [{hora(a['date'])}] {a['mensaje']}")


# ---------------------------------------------------------------
# 5. RÉCORDS DE UN SOCIO (solo si se pasa un nombre)
# ---------------------------------------------------------------
if len(sys.argv) > 1:
    nombre = sys.argv[1]
    print(f"\n5. RÉCORDS DE {nombre.upper()}")
    records = list(db.records.find({"user_name": nombre}).sort("max_kg", -1))
    for r in records:
        print(f"   {r['max_kg']:6g} kg  {r['exercise_name']}  (desde el {r['date'].astimezone():%d/%m %H:%M})")
    if not records:
        print("   No hay récords con ese nombre (revisa mayúsculas y tildes).")
print()
