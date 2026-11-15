from pymongo import MongoClient

client = MongoClient("mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0")
db = client["gymtracker"]

db.test.insert_one({"mensaje": "Hola desde Python"})
print(db.test.find_one())