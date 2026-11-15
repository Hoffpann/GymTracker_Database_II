import json
import urllib.request
from pymongo import MongoClient

URL = "https://raw.githubusercontent.com/yuhonas/free-exercise-db/main/dist/exercises.json"

# 1. Conectar con las 3 copias
client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0")
db = client["gymtracker"]

# 2. Borrar la colección de prueba
db.test.drop()

# 3. Descargar el catálogo de internet
print("Descargando catálogo...")
with urllib.request.urlopen(URL) as respuesta:
    ejercicios = json.loads(respuesta.read().decode("utf-8"))
print(f"Descargados {len(ejercicios)} ejercicios")

# 4. Guardarlos en MongoDB (borrando antes por si lo ejecutas dos veces)
db.exercises.drop()
db.exercises.insert_many(ejercicios)

# 5. Crear índices
db.exercises.create_index([("name", "text")])
db.exercises.create_index("primaryMuscles")

print("Guardados en MongoDB:", db.exercises.count_documents({}))
