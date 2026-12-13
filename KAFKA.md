# GymTracker — Real-time ingestion with Apache Kafka (KRaft) and MongoDB

This document extends our MongoDB project (GymTracker) with a real-time streaming pipeline built on **Apache Kafka in KRaft mode** (no ZooKeeper).
Everything runs locally with Docker and Python, and any student can reproduce it by following section 3.

- Previous work (MongoDB demo, data model, replica set): [`README.md`](README.md) and [`docs/fundamentals.md`](docs/fundamentals.md)
- Team: Alex Hoffmann, Javier de Benita, Miguel Pérez

---

## 1. Selected use case

### The real-time scenario

A gym where members log workouts from their phones, while a **simulator** keeps generating new workouts continuously (one every 1–3 seconds).
Every new workout is an **event** that several parts of the system must react to, in real time and independently:

| Who reacts | What it does | Where the result goes |
|---|---|---|
| Notifications service (`avisos.py`) | Writes a short message ("Sara has done a shoulder workout…") | `notifications` collection → shown live on the gym projector |
| Personal records service (`records.py`) | Checks whether the member lifted more than ever on each exercise and prints 🏆 when they do | `records` collection → a live leaderboard of best lifts |

It is a mix of two classic streaming use cases: **activity feed** (notifications) and **leaderboard** (records).

### Why MongoDB fits this streaming workload

- **One event = one document.** A workout has a variable list of exercises, and each exercise has a variable list of sets. In MongoDB the whole workout is a single document, so the event travels through Kafka as one JSON message and is stored without being split into tables.
- **Flexible schema.** There are 10 workout types with different shapes: strength has `sets` with `kg`, cardio has `distance_km` and `minutes`, HIIT has `rounds`. The consumers store whatever arrives, with no migrations.
- **Fast single-document writes.** Each consumer does one small write per event (an upsert). A single-document write is atomic in MongoDB, so no transactions are needed.
- **High availability.** The database is a 3-node replica set with automatic failover, and writes use `w=majority`, so an acknowledged write survives the loss of one node.
- **Change streams.** MongoDB can push every new insert to a program in real time. We use this to feed Kafka (section 2).
- **Aggregation pipelines** let us query the results (leaderboard, ingestion rate, completeness checks) directly in the database (section 5).

---

## 2. System architecture

### Diagram

```
 ┌──────────────┐   ┌──────────────┐
 │ simulador.py │   │ app.py (web) │        event sources: continuous + manual
 └──────┬───────┘   └──────┬───────┘
        │ insert           │ insert
        ▼                  ▼
 ┌─────────────────────────────────────────────┐
 │  MongoDB replica set rs0  (Docker)          │
 │  mongo1:27017  mongo2:27018  mongo3:27019   │
 │  collection: workouts                       │
 └──────────────────────┬──────────────────────┘
                        │ change stream (inserts)
                        ▼
              ┌───────────────────┐
              │  notificador.py   │  PRODUCER
              └─────────┬─────────┘
                        │ key = user_id, value = workout (JSON)
                        ▼
 ┌─────────────────────────────────────────────┐
 │  Kafka 4.3.1, KRaft mode (Docker)           │
 │  topic "entrenos": partition 0 | 1 | 2      │
 └──────────┬───────────────────────┬──────────┘
            │ group "avisos"        │ group "records"
            ▼                       ▼
     ┌─────────────┐         ┌─────────────┐
     │  avisos.py  │         │ records.py  │   CONSUMERS
     └──────┬──────┘         └──────┬──────┘
            │ upsert                │ insert / update
            ▼                       ▼
     notifications              records        (MongoDB collections)
            │
            ▼
     app.py → projector page (polls every second)
```

### Components and their role

| Component | Technology | Role |
|---|---|---|
| **Kafka (KRaft mode)** | `apache/kafka:4.3.1`, one node | Stores the stream of workout events in the topic `entrenos` and delivers it to every consumer group. The node is both **broker** (stores messages) and **controller** (stores cluster metadata with the Raft protocol), so ZooKeeper is not needed. |
| **Producer** | `notificador.py` (Python, `confluent-kafka`) | Listens to new workouts with a MongoDB change stream and publishes each one to Kafka. |
| **Consumers** | `avisos.py` and `records.py` (Python, `confluent-kafka`) | Each one is in its own consumer group, so **both receive every event**. They transform the event and write the result to MongoDB. |
| **NoSQL database** | MongoDB 7, replica set of 3 nodes | Source of truth for workouts, and destination of the consumers' results. |
| **Event generators** | `simulador.py` (continuous), `app.py` (phones) | Create the workouts. |

### Design decision: why the producer reads from MongoDB

The usual picture is *generator → Kafka → consumer → database*. We put MongoDB first and Kafka after it. This pattern is called **Change Data Capture (CDC)**:

- The workout is **saved first** (with `w=majority`), so the member never loses a workout even if Kafka is down.
- **MongoDB is the single source of truth.** Kafka only distributes events that really happened in the database.
- **All workouts enter the pipeline the same way**, whether they come from the simulator or a phone, and the generators did not need any change.
- This is the same idea as the Debezium MongoDB connector, written by hand in about 80 lines.

The cost is one extra hop: the event is written to MongoDB, read back by the change stream and then sent to Kafka.

### Topic, partitions, key and message format

| Property | Value | Why |
|---|---|---|
| Topic | `entrenos` ("workouts") | One topic for one type of event |
| Partitions | **3** | Up to 3 consumers of the same group can read in parallel |
| Replication factor | **1** | There is a single broker, so only one copy is possible |
| Key | `user_id` of the member (string) | Same key → same partition → the workouts of one member are always **in order**. `records.py` needs this: it compares each workout with the member's previous best. |
| Value | The full workout document, as **MongoDB Extended JSON** (`bson.json_util.dumps`) | Keeps the types: `ObjectId` and dates survive the trip and come back as real types with `json_util.loads` |
| Retention | Kafka default (7 days) | A consumer that is stopped can catch up later |
| Consumer groups | `avisos`, `records` | Different groups = each group receives every message and keeps its own **offset** |

Example message (a strength workout, shortened):

```
key:   "6757f3a1c2d4e5f6a7b8c9d0"
value:
{
  "_id":        {"$oid": "6758a1b2c3d4e5f6a7b8c9d1"},
  "user_id":    {"$oid": "6757f3a1c2d4e5f6a7b8c9d0"},
  "user_name":  "Sara Moreno",
  "date":       {"$date": "2026-12-12T18:30:00Z"},
  "type":       "empuje",
  "mode":       "fuerza",
  "exercises": [
    {"exercise_id": "Alternating_Cable_Shoulder_Press",
     "name": "Alternating Cable Shoulder Press",
     "sets": [{"reps": 10, "kg": 50}, {"reps": 8, "kg": 60}]}
  ],
  "total_kg":      980,
  "duration_min":  55,
  "calories_kcal": 410,
  "rpe":           7
}
```

A cardio workout has `distance_km`, `minutes` and `avg_bpm` instead of `sets`; a stretching workout has `hold_sec` and `sets` as a number. The consumers handle all shapes.

---

## 3. Setup and execution guide

### Requirements

**Docker Desktop**, **Python 3.9+**, **Git** and, optionally, **MongoDB Compass**.
**Windows:** write `python` instead of `python3`, use PowerShell, and run every command from the project folder (`cd GymTracker_Database_II`).

### Step 1 — Get the code and map the MongoDB host names (once)

```bash
git clone https://github.com/Hoffpann/GymTracker_Database_II.git
cd GymTracker_Database_II

# The replica set announces its nodes as mongo1/2/3: map those names to this computer
echo "127.0.0.1 mongo1 mongo2 mongo3" | sudo tee -a /etc/hosts      # macOS / Linux
# Windows (PowerShell as administrator):
# Add-Content C:\Windows\System32\drivers\etc\hosts "127.0.0.1 mongo1 mongo2 mongo3"
```

### Step 2 — Start Kafka (KRaft) and MongoDB

```bash
docker compose up -d       # 3 MongoDB nodes + replica set init + Kafka. Wait ~15 s
docker ps                  # expected: mongo1, mongo2, mongo3, kafka
```

Kafka's KRaft configuration is in `docker-compose.yml`:

```yaml
KAFKA_NODE_ID: 1
KAFKA_PROCESS_ROLES: broker,controller             # KRaft: broker and controller in one process
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093   # the controller quorum: only this node
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
```

Port 9092 is for clients (our Python scripts) and port 9093 is for the controller (Raft metadata). There is **no ZooKeeper container**.

**Check that Kafka runs in KRaft mode:**

```bash
docker exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

Expected: `LeaderId: 1` and `CurrentVoters` with node 1. This command only works in KRaft mode: it shows the Raft quorum that replaces ZooKeeper.

**Check MongoDB:**

```bash
docker exec mongo1 mongosh --quiet --eval "rs.status().members.map(m => m.name + ' -> ' + m.stateStr)"
# expected: 1 PRIMARY + 2 SECONDARY
```

### Step 3 — Create the topic (once)

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic entrenos --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic entrenos
# expected: PartitionCount: 3, ReplicationFactor: 1, Leader: 1 for partitions 0, 1 and 2
```

### Step 4 — Python environment and initial data (once)

```bash
python3 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt   # pymongo, flask, confluent-kafka

python3 load_exercises.py         # 880 real exercises → "exercises"
python3 crear_socios.py           # 30 members         → "users"
```

### Step 5 — Run the pipeline (one terminal per program)

Open 4 terminals in the project folder (activate the `venv` in each one) and start them in this order:

```bash
python3 notificador.py            # T1  PRODUCER:  "Notificador escuchando entrenos nuevos..."
python3 avisos.py                 # T2  CONSUMER:  "Avisos esperando mensajes de Kafka..."
python3 records.py                # T3  CONSUMER:  "Records esperando mensajes de Kafka..."
python3 simulador.py              # T4  generates a workout every 1–3 s, continuously
```

What you should see:

- **T4** prints each workout it inserts into MongoDB.
- **T1** prints `✅ Publicado en 'entrenos' · partición N · offset M` for each one.
- **T2** prints the workout and `(leído de la partición N, offset M)`.
- **T3** prints `🏆 ¡Récord! …` when a member beats a personal best (the first time a member does an exercise, it only saves the mark silently).

Optional: `python3 app.py` (port 5001) to log workouts from a phone and see the notifications at `http://localhost:5001/proyector`.

### Step 6 — Verify that the data is stored in MongoDB

```bash
python3 consultas.py                     # completeness check, ingestion rate, leaderboard, latest notifications
python3 consultas.py "Sara Moreno"       # also the personal records of one member
```

In the output, `pendientes` (pending) should be 0 or a small number that drops to 0 a second later.
The same queries in `mongosh` and Compass are in section 5.

### Step 7 — Verify from the Kafka side

```bash
# Read the messages stored in the topic (Ctrl+C to stop)
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic entrenos --from-beginning --property print.key=true --property print.partition=true

# Offsets and lag of each consumer group
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```

`LAG` is the number of messages a group has not read yet. With all consumers running, it should be 0 or close to 0.

### Fault-tolerance checks (optional)

- **A consumer falls:** stop `records.py` (Ctrl+C), wait 30 s, start it again. It processes the workouts it missed: Kafka kept them and remembers the group's offset.
- **The producer falls:** stop `notificador.py`, wait, start it again. It prints `retomando por donde se quedó` and publishes the workouts inserted while it was stopped, because it saves its change-stream **resume token** in the `estado_notificador` collection.
- **A MongoDB node falls:** `docker stop <PRIMARY>`. The other two nodes elect a new PRIMARY within seconds and the pipeline continues. `docker start <node>` to bring it back.

### Stop and reset

```bash
# Ctrl+C in every terminal, then:
docker compose stop        # stop the containers, keep the data
docker compose down        # remove the containers (MongoDB data stays in volumes; Kafka messages are removed)
docker compose down -v     # also wipe all MongoDB data
```

To start from empty workouts without reloading the catalog:

```bash
docker exec mongo1 mongosh --quiet "mongodb://mongo1:27017,mongo2:27018,mongo3:27019/gymtracker?replicaSet=rs0" --eval "db.workouts.deleteMany({}); db.notifications.deleteMany({}); db.records.deleteMany({}); db.estado_notificador.deleteMany({})"
```

### Troubleshooting

| Problem | Fix |
|---|---|
| Python waits ~30 s and fails | The `hosts` line is missing, or Docker is not running |
| `Connection refused` / `localhost:9092` | Kafka is not running: `docker compose up -d` and check `docker ps` |
| `Unknown topic or partition` | The topic does not exist: run step 3. Recreating the `kafka` container (for example after changing `docker-compose.yml`) deletes the topic, so run step 3 again |
| T1 publishes but T2/T3 print nothing | The consumers were started with a different topic, or Kafka was recreated: restart them |
| No 🏆 in T3 | Normal: the first time only saves the mark. It appears when a member beats it |
| Every workout appears twice | Two notifiers running: stop one |
| `docker compose` "no configuration file provided" | You are not in the project folder |

---

## 4. Code explanation

### Producer — `notificador.py`

1. **Connections.** MongoDB with `w=majority`, and a Kafka `Producer` on `localhost:9092` with `message.timeout.ms = 10000` (if Kafka does not confirm a message in 10 s, it counts as failed).
2. **Where it stopped.** It reads the last **resume token** from `estado_notificador` (`{_id: "change_stream", token: ...}`). If there is one, the change stream starts right after the last workout it published.
3. **Main loop.** `db.workouts.watch([{"$match": {"operationType": "insert"}}], resume_after=token)` returns each new workout. For each one:
   - `produce(topic="entrenos", key=str(user_id), value=json_util.dumps(workout), callback=confirmado)`
   - `flush()` waits until Kafka confirms the message (the callback prints partition and offset, or the error).
   - **If Kafka confirmed:** the new resume token is saved in MongoDB (`update_one` with `upsert`).
   - **If Kafka failed:** the token is **not** saved. The loop waits 5 s and reopens the change stream from the last confirmed token, so the same workout is sent again.
4. **Errors.** `OperationFailure` (the saved token is too old for the oplog) → start from now. `PyMongoError` (for example during a PRIMARY election) → retry after 1 s.

The result is **at-least-once delivery**: a workout can be published twice (if the program stops between Kafka's confirmation and saving the token), but it is never lost. The consumers are written to tolerate duplicates.

### Consumer 1 — `avisos.py` (group `avisos`)

1. `Consumer` with `group.id = "avisos"` and `auto.offset.reset = "earliest"` (the first time, read the topic from the beginning; after that, continue from the group's committed offset). Offsets are committed automatically.
2. Loop: `poll(1.0)` → `json_util.loads(message.value())` → the workout, with real `ObjectId` and dates.
3. It builds the text of the notification and **inserts it only if it does not exist yet**:
   ```python
   db.notifications.update_one(
       {"workout_id": workout["_id"]},
       {"$setOnInsert": {"tipo": "entreno", "user_id": ..., "user_name": ..., "mensaje": ..., "date": workout["date"]}},
       upsert=True)
   ```
   If the same message arrives twice, the second write changes nothing: the consumer is **idempotent**.
4. On exit, `consumer.close()` leaves the group cleanly.

### Consumer 2 — `records.py` (group `records`)

1. Same topic, **different group**, so it receives every message too, independently of `avisos.py`.
2. For each exercise with a list of sets and weight > 0, it takes the maximum `kg` of the workout.
3. It looks up the member's best mark for that exercise in `records` (unique index on `(user_id, exercise_id)`):
   - no mark → **insert** it (the starting mark, no message)
   - higher weight → **update** `max_kg` and `date`, and print `🏆 ¡Récord! Sara Moreno · Alternating Cable Shoulder Press: 50 kg → 60 kg`
   - lower or equal → nothing
4. Reprocessing the same message does nothing, because the weight is no longer higher than the stored mark: it is idempotent. The key (`user_id`) guarantees that a member's workouts arrive in order.

### Configuration and environment

| Setting | Value | Where |
|---|---|---|
| Kafka bootstrap server | `localhost:9092` | `notificador.py`, `avisos.py`, `records.py` |
| MongoDB connection | `mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0&w=majority` | all scripts |
| Database | `gymtracker` | all scripts |
| Producer timeout | `message.timeout.ms = 10000` | `notificador.py` |
| Consumer start | `auto.offset.reset = earliest` | `avisos.py`, `records.py` |
| Python libraries | `pymongo`, `flask`, `confluent-kafka` | `requirements.txt` |
| Images | `mongo:7`, `apache/kafka:4.3.1` | `docker-compose.yml` |

### Files of this project

| File | Role |
|---|---|
| `docker-compose.yml` | 3 MongoDB nodes, replica set init, Kafka in KRaft mode |
| `notificador.py` | Kafka producer (change stream → topic `entrenos`) |
| `avisos.py` | Kafka consumer → `notifications` |
| `records.py` | Kafka consumer → `records` |
| `simulador.py` | Continuous event generator (`--cada S` seconds between workouts, `--max N`) |
| `app.py`, `static/` | Web for phones and projector page |
| `load_exercises.py`, `crear_socios.py`, `generador_historial.py` | Dataset loaders |
| `consultas.py` | Verification and queries (section 5) |
| `estadisticas.py` | 6 aggregation reports from the MongoDB project |

---

## 5. Querying the data

### Option A — the script

```bash
python3 consultas.py "Sara Moreno"
```

It runs 5 queries: (1) how many recent workouts already reached `notifications` through Kafka, (2) ingestion rate per minute, (3) leaderboard of best lifts, (4) latest notifications, (5) records of one member.

### Option B — `mongosh` or Compass

Open a shell (or use the *Mongosh* tab in Compass with `mongodb://mongo1:27017,mongo2:27018,mongo3:27019/?replicaSet=rs0`):

```bash
docker exec -it mongo1 mongosh "mongodb://mongo1:27017,mongo2:27018,mongo3:27019/gymtracker?replicaSet=rs0"
```

**Query 1 — Leaderboard: the 10 heaviest lifts in the gym** (result of `records.py`)

```javascript
db.records.find({}, { _id: 0, user_name: 1, exercise_name: 1, max_kg: 1 })
  .sort({ max_kg: -1 }).limit(10)
```

**Query 2 — Personal records of one member**

```javascript
db.records.find({ user_name: "Sara Moreno" }, { _id: 0, exercise_name: 1, max_kg: 1, date: 1 })
  .sort({ max_kg: -1 })
```

**Query 3 — Latest notifications written by the consumer** (what the projector shows)

```javascript
db.notifications.find({ workout_id: { $exists: true } }, { _id: 0, mensaje: 1, date: 1 })
  .sort({ date: -1 }).limit(5)
```

**Query 4 — Completeness: did every workout of the last hour go through Kafka?**

```javascript
db.workouts.aggregate([
  { $match: { date: { $gte: new Date(Date.now() - 60 * 60 * 1000) } } },
  { $lookup: { from: "notifications", localField: "_id", foreignField: "workout_id", as: "aviso" } },
  { $group: { _id: null,
              workouts: { $sum: 1 },
              with_notification: { $sum: { $cond: [{ $gt: [{ $size: "$aviso" }, 0] }, 1, 0] } } } }
])
```

`workouts` and `with_notification` should be equal (or differ only by the last second of events).

**Query 5 — Ingestion rate: workouts per minute in the last 10 minutes**

```javascript
db.workouts.aggregate([
  { $match: { date: { $gte: new Date(Date.now() - 10 * 60 * 1000) } } },
  { $group: { _id: { $dateTrunc: { date: "$date", unit: "minute" } }, workouts: { $sum: 1 } } },
  { $sort: { _id: 1 } }
])
```

Queries 4 and 5 only count workouts dated in the last hour or 10 minutes, so the historical workouts from `generador_historial.py` (dated in the past and never sent to Kafka) do not distort them.

---

## 6. Reflection

### Difficulties we found

- **Host names of the replica set.** The MongoDB nodes announce themselves as `mongo1/2/3`, so the computer needs those names in its `hosts` file. Without that line, Python waits 30 s and fails. Kafka has the same problem in a different form: the **advertised listener** must be `localhost:9092` because the Python scripts run outside Docker.
- **Lost events when the producer restarted.** In the first version the change-stream resume token was kept only in memory. Workouts saved while `notificador.py` was stopped were never published. We fixed it by saving the token in MongoDB (`estado_notificador`).
- **Lost events when Kafka was down.** We then noticed that the token advanced even if Kafka had not confirmed the message. Now the token is saved only after Kafka's confirmation, and a failed message is retried.
- **Duplicates.** Because of at-least-once delivery, a workout can arrive twice. We made both consumers idempotent (`$setOnInsert` + upsert, and "update only if higher").
- **Flexible schema, real bug.** Stretching workouts store `sets` as a number, while strength workouts store a list. The first consumer crashed on it, so the code now checks the type. This is the downside of not having a schema.
- **Bulk history vs. stream.** `generador_historial.py` inserts ~1,500 past workouts at once. If the producer is running (or resumes from an old token), all of them are published. The demo deletes the saved token before restarting the producer.
- **Different environments.** We developed on macOS and tested on Windows (`python` vs `python3`, PowerShell, paths).

### Strengths of combining Kafka with MongoDB

- **Decoupling.** Adding the records feature did not change the producer or the notifications. A new feature is just a new consumer group.
- **Buffering and replay.** If a consumer is down, Kafka keeps the messages (7 days by default) and the consumer catches up from its offset.
- **Ordering where it matters.** The `user_id` key keeps each member's workouts in order, while different members are processed in parallel.
- **Durable at both ends.** The event is stored in MongoDB with `w=majority` before it enters Kafka, and the consumers' results are stored in MongoDB too.
- **Documents travel well.** A workout document becomes one Extended JSON message and goes back to a document without any mapping.

### Limitations

- **Single Kafka broker, replication factor 1.** If the broker is lost, unconsumed messages are lost too (MongoDB still has the workouts, but not the delivery state). Kafka is the single point of failure of the pipeline, while MongoDB has 3 nodes. Production would use at least 3 brokers and `replication.factor = 3`.
- **No Kafka volume.** Removing the `kafka` container (`docker compose down`) deletes the topic and its messages.
- **The topic is created by hand** (step 3).
- **Extra hop (CDC).** The event goes MongoDB → change stream → Kafka → MongoDB, which adds latency compared with producing directly to Kafka.
- **First run.** The very first time the producer starts there is no saved token, so if Kafka failed on that first workout, it would not be retried.
- **No schema for messages** (no Schema Registry or `$jsonSchema`): a malformed workout would reach the consumers.
- **No security:** no authentication or TLS on Kafka or MongoDB. Fine locally, never in production.
- **More moving parts:** 4 containers and 3–4 Python processes to start.

### Scalability

- **Kafka:** 3 partitions allow up to 3 instances of `avisos.py` in the same group, each reading one partition. More load → more partitions and more consumer instances. Brokers can be added to spread partitions.
- **MongoDB:** the replica set scales reads and availability, not writes (all writes go to the PRIMARY). For more write volume the next step is **sharding**, for example on a hashed `user_id`, which would match the Kafka key.
- **Producer:** there is only one `notificador.py`. Two would publish every workout twice. Scaling it would need splitting the change stream (for example, one producer per shard).

### Consistency

- **MongoDB:** `w=majority` writes, reads from the PRIMARY → strong consistency. During a PRIMARY election writes pause for a few seconds (CP in the CAP theorem).
- **Pipeline:** **at-least-once** delivery + **idempotent consumers** = the result in MongoDB is the same as with exactly-once delivery.
- **Between collections:** eventual consistency. A workout is in `workouts` a moment before its notification and record exist (typically under a second in our tests). The completeness query (section 5, query 4) checks it.
- **Order:** guaranteed per member (same key → same partition), not across members, which our use case does not need.

### Performance and ingestion rate

- **Our load is small:** the simulator generates one workout every 1–3 s (about 20–60 per minute), plus the phones. Kafka and MongoDB handle this easily, and the consumer lag stays at 0. We did not run a load test, so we do not claim a maximum rate.
- **The main bottleneck is our producer design:** it calls `flush()` after **every** message and then writes the token to MongoDB with `w=majority`. That is one Kafka round-trip plus one MongoDB majority write per event. We chose safety over speed.
- **How to raise the rate:** confirm in batches (flush every N messages or every few ms, saving the token of the last confirmed one), enable producer compression and batching (`linger.ms`), and use `bulk_write` in the consumers instead of one write per message.
- **How to measure it:** `consultas.py` (query 5) shows workouts per minute stored in MongoDB, and `kafka-consumer-groups.sh --describe` shows the lag. If the lag keeps growing, the consumers are slower than the producer.
