import random
import unicodedata
from pymongo import MongoClient

client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0")
db = client["gymtracker"]

NOMBRES = [
    "Xabier Ariznabarreta", "Yahia Borhane", "Lucía Barbero", "Marcos Betanzos",
    "Daniel Cervera", "Hugo Salomon", "Geremi Contreras", "Javier de Benita",
    "Daniel Díaz", "Jaime Domínguez", "Yago Echenique", "Alejandro Gómez",
    "Pablo Güell", "Anuar Haddad", "Yanis Hamani", "Alex Hoffmann",
    "Francisco Ibarrondo", "Mario Macarrón", "Carlos Martínez", "Jaime Matute",
    "Sara Moreno", "Georgi Nikolov", "Juan Ocariz", "Jorge Pérez",
    "Miguel Pérez", "Javier Pérez", "Adrián Piña", "Darío Ramos",
    "Juan Rodríguez", "Daiana Varzari",
]

# Fuerza base (kg) según el nivel
BASE_KG = {"beginner": (20, 40), "intermediate": (35, 60), "advanced": (55, 85)}

def email_de(nombre):
    # "Lucía Barbero" -> "lucia.barbero@gym.com" (sin tildes ni espacios)
    limpio = unicodedata.normalize("NFD", nombre.lower())
    limpio = "".join(c for c in limpio if unicodedata.category(c) != "Mn")
    return limpio.replace(" ", ".") + "@gym.com"

# Semilla fija: todos los ordenadores generan los mismos socios
azar = random.Random(2627)

socios = []
for nombre in NOMBRES:
    nivel = azar.choice(list(BASE_KG))
    socios.append({
        "name": nombre,
        "email": email_de(nombre),
        "goal": azar.choice(["fuerza", "hipertrofia", "cardio"]),
        "level": nivel,
        "base_kg": azar.randint(*BASE_KG[nivel]),
    })

# Empezamos limpio: los entrenos antiguos apuntan a socios que ya no existen
db.users.drop()
db.workouts.drop()
db.users.create_index("email", unique=True)
db.users.insert_many(socios)

print("Socios creados:", db.users.count_documents({}))
for s in db.users.find().limit(5):
    print(f"  {s['name']:22} {s['goal']:12} {s['level']:13} {s['base_kg']} kg")