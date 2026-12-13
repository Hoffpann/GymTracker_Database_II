# GymTracker with Kafka

Team: Alex Hoffmann, Javier de Benita, Miguel Pérez

This is the second part of our GymTracker project. In the first part we built a gym app on a 3-node MongoDB replica set (see `README.md`). Now we added Apache Kafka, running in KRaft mode (no ZooKeeper), so that new workouts are sent as events to other programs in real time.

## 1. Use case

Members log workouts from their phones, and a simulator creates a new workout every 1–3 seconds. Each new workout is an event, and two programs react to it:

- `avisos.py` writes a short notification ("Sara has done a push workout…") that appears on the gym projector.
- `records.py` checks if the member lifted more than ever on an exercise and saves the new personal record.

So it is a live activity feed plus a leaderboard.

**Why MongoDB.** A workout has a list of exercises, and each exercise has a list of sets. In MongoDB the whole workout is one document, so it goes through Kafka as one JSON message and is saved back the same way. Different workout types have different fields (cardio has distance, strength has sets and kg), and MongoDB accepts all of them without changing any schema. The replica set also gives us automatic failover if a node goes down.

## 2. Architecture

```
simulador.py / app.py (phones)
          │ insert
          ▼
MongoDB replica set (mongo1, mongo2, mongo3) ── collection "workouts"
          │ change stream
          ▼
notificador.py  (producer)
          │ key = user_id, value = workout as JSON
          ▼
Kafka, topic "entrenos" (3 partitions)
          │                          │
   group "avisos"              group "records"
          ▼                          ▼
     avisos.py                  records.py
          ▼                          ▼
   "notifications"              "records"
          ▼
   app.py → projector page
```

| Component | What it does |
|---|---|
| Kafka (`apache/kafka:4.3.1`) | One node that is both broker and controller (KRaft). Stores the events and delivers them. |
| `notificador.py` | Producer. Watches new workouts in MongoDB and publishes each one to Kafka. |
| `avisos.py`, `records.py` | Consumers, each in its own group, so both get every event. |
| MongoDB | Stores the workouts and the results of the consumers. |

**Why MongoDB goes before Kafka.** The usual setup is generator → Kafka → database. We save the workout in MongoDB first and then publish it from the change stream (this is called Change Data Capture). This way a workout is never lost even if Kafka is down, and the web and the simulator did not need any changes. The downside is one extra step.

**Topic**

| | |
|---|---|
| Name | `entrenos` |
| Partitions | 3, so up to 3 consumers of one group can read in parallel |
| Replication factor | 1, because we only have one broker |
| Key | `user_id`. The same member always goes to the same partition, so their workouts arrive in order (`records.py` needs that) |
| Value | The full workout in MongoDB Extended JSON, so ids and dates keep their type |

Example message (shortened):

```
key:   "6757f3a1c2d4e5f6a7b8c9d0"
value: {"user_name": "Sara Moreno", "type": "empuje",
        "exercises": [{"name": "Alternating Cable Shoulder Press",
                       "sets": [{"reps": 10, "kg": 50}, {"reps": 8, "kg": 60}]}],
        "total_kg": 980, ...}
```

## 3. How to run it

You need Docker Desktop, Python 3.9+ and Git. On Windows use `python` instead of `python3` and `venv\Scripts\activate` to activate the environment.

**1. Get the code and add the MongoDB host names (once)**

```bash
git clone https://github.com/Hoffpann/GymTracker_Database_II.git
cd GymTracker_Database_II
echo "127.0.0.1 mongo1 mongo2 mongo3" | sudo tee -a /etc/hosts
# Windows, PowerShell as administrator:
# Add-Content C:\Windows\System32\drivers\etc\hosts "127.0.0.1 mongo1 mongo2 mongo3"
```

**2. Start MongoDB and Kafka**

```bash
docker compose up -d     # wait about 15 s
docker exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

The second command only works in KRaft mode. It should show `LeaderId: 1`.

**3. Create the topic (once)**

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic entrenos --partitions 3 --replication-factor 1
```

**4. Install and load data (once)**

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python3 load_exercises.py
python3 crear_socios.py
```

**5. Run the pipeline, one terminal each**

```bash
python3 notificador.py    # producer
python3 avisos.py         # consumer
python3 records.py        # consumer
python3 simulador.py      # creates workouts
```

The producer prints the partition and offset of each message, `avisos.py` prints each workout it reads, and `records.py` prints 🏆 when someone beats a record. Optional: `python3 app.py` and open `http://localhost:5001/proyector`.

**6. Check the results**

```bash
python3 consultas.py "Sara Moreno"
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```

The second command shows the offset and the lag of each group. With everything running, the lag should be 0.

**To reset:** `docker compose down -v` deletes everything. Note that `docker compose down` also deletes the topic, so step 3 has to be repeated.

## 4. Code

**`notificador.py` (producer).** It opens a change stream on `workouts` and, for every insert, sends the workout to Kafka with `user_id` as the key. It waits for Kafka to confirm (`flush()`) and only then saves the change stream's resume token in the `estado_notificador` collection. If the program stops, it continues from that token when it starts again. If Kafka does not confirm, the token is not saved and the same workout is sent again 5 s later. So a workout can be sent twice, but it is not lost.

**`avisos.py` (consumer, group `avisos`).** Reads each message, turns it back into a document and writes a notification with an upsert on `workout_id`. If the same workout arrives twice, the second write does nothing.

**`records.py` (consumer, group `records`).** For each exercise with weight, it takes the heaviest set and compares it with the member's record in `records` (unique index on `user_id` + `exercise_id`). If there is no record it saves one; if the new weight is higher it updates it and prints 🏆. Reading the same message twice changes nothing.

Settings: Kafka at `localhost:9092`, MongoDB at `mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0`, database `gymtracker`. Libraries: `pymongo`, `flask`, `confluent-kafka`.

## 5. Queries

`python3 consultas.py` runs all of them. In `mongosh` or Compass:

**Top 10 lifts in the gym**

```javascript
db.records.find({}, {_id: 0, user_name: 1, exercise_name: 1, max_kg: 1}).sort({max_kg: -1}).limit(10)
```

**Records of one member**

```javascript
db.records.find({user_name: "Sara Moreno"}, {_id: 0, exercise_name: 1, max_kg: 1}).sort({max_kg: -1})
```

**Did every workout of the last hour go through Kafka?**

```javascript
db.workouts.aggregate([
  {$match: {date: {$gte: new Date(Date.now() - 3600000)}}},
  {$lookup: {from: "notifications", localField: "_id", foreignField: "workout_id", as: "n"}},
  {$group: {_id: null, workouts: {$sum: 1},
            with_notification: {$sum: {$cond: [{$gt: [{$size: "$n"}, 0]}, 1, 0]}}}}
])
```

Both numbers should be the same.

**Workouts per minute (last 10 minutes)**

```javascript
db.workouts.aggregate([
  {$match: {date: {$gte: new Date(Date.now() - 600000)}}},
  {$group: {_id: {$dateTrunc: {date: "$date", unit: "minute"}}, n: {$sum: 1}}},
  {$sort: {_id: 1}}
])
```

## 6. Reflection

**Problems we had**

- At first the resume token was only kept in memory, so workouts saved while the producer was stopped were never sent. We now store it in MongoDB.
- The token was also saved even when Kafka had not confirmed the message. Now we only save it after the confirmation.
- Stretching workouts store `sets` as a number instead of a list, and that crashed the first consumer. That is the price of not having a fixed schema.
- If the producer is running while `generador_historial.py` inserts its 1,500 old workouts, all of them get published. Before the demo we delete the saved token.
- Kafka and MongoDB both needed the right host names to be reachable from Python outside Docker (`localhost:9092` for Kafka, the `hosts` file for MongoDB).

**Good points**

- Adding records did not touch the producer or the notifications. A new feature is just a new consumer group.
- If a consumer stops, Kafka keeps the messages and the consumer continues from its offset.
- The key keeps each member's workouts in order.
- A workout document goes through Kafka as one message without any conversion.

**Limitations**

- One Kafka broker with replication factor 1: if it fails, the pipeline stops. In production we would use 3 brokers.
- Kafka has no volume and the topic is created by hand.
- The consumers commit offsets automatically, so if one crashes right after reading a message and before writing to MongoDB, that message could be skipped. Committing after the write would fix it.
- No authentication on Kafka or MongoDB. Fine on a laptop, not in production.

**Scalability, consistency and performance**

- With 3 partitions we can run up to 3 copies of a consumer in the same group. More load means more partitions and more consumers. MongoDB could be sharded by `user_id`, the same field as the Kafka key.
- Writes in MongoDB use `w=majority`. Between collections the data is eventually consistent: a notification appears a moment after its workout.
- Our load is small (20–60 workouts per minute) and the lag stays at 0. We did not run a load test. The slowest part is our producer, which waits for Kafka and writes to MongoDB after every single message. We chose safety over speed; sending in batches would be faster.