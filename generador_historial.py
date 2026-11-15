import random
from collections import Counter
from datetime import datetime, timedelta, timezone

# Reutilizamos todo lo del simulador: conexión, socios y la función que fabrica entrenos
from simulador import db, socios, crear_entreno

DIAS_HISTORIAL = 90

# Semilla fija: cualquiera que lo ejecute obtiene la misma "forma" de datos
random.seed(2627)

# Cada socio entrena 3, 4 o 5 días por semana
dias_por_semana = {s["_id"]: random.choice([3, 4, 5]) for s in socios}

ahora = datetime.now(timezone.utc)
entrenos = []

# Recorremos los días desde el más antiguo hasta ayer, en orden.
# Así los pesos van subiendo con el tiempo y se ve progreso real.
for d in range(DIAS_HISTORIAL, 0, -1):
    dia = (ahora - timedelta(days=d)).replace(hour=0, minute=0, second=0, microsecond=0)
    for socio in socios:
        # Probabilidad de entrenar ese día = días por semana / 7
        if random.random() < dias_por_semana[socio["_id"]] / 7:
            hora = timedelta(hours=random.randint(7, 21), minutes=random.randint(0, 59))
            entreno = crear_entreno(socio, dia + hora)
            if entreno:
                entrenos.append(entreno)

# Borramos lo anterior y guardamos todo de golpe
db.workouts.delete_many({})
db.workouts.insert_many(entrenos)

print(f"Entrenos creados: {len(entrenos)} (últimos {DIAS_HISTORIAL} días)")
print("Por tipo:", dict(Counter(e["type"] for e in entrenos)))