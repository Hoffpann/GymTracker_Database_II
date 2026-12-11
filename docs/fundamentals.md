# MongoDB fundamentals, data model and critical reflection

## 1. What MongoDB is

A **document database** (NoSQL). Data is stored as **documents** (BSON, binary JSON with types like `Date`
and `ObjectId`) inside **collections** (≈ tables without a fixed schema).

**Solves better than SQL:** nested data (one workout = one document, one query, no JOINs), flexible schema
(strength, cardio and HIIT workouts share a collection with different fields, no `ALTER TABLE`),
built-in high availability (replica sets) and built-in horizontal scaling (sharding).
**Typical uses:** catalogs, profiles, content management, event logs, IoT, mobile backends.

| Concept | Plain meaning |
|---|---|
| **Replica set** | Nodes holding the same data. Ours: 3 (`rs0`). |
| **PRIMARY / SECONDARY** | Only the PRIMARY accepts writes; secondaries copy it and take over if it fails. |
| **Why 3 nodes** | Elections need a **majority**: with 3, one failure leaves 2 (a majority); with 2, it leaves no majority. |
| **oplog** | The PRIMARY's journal of changes. Secondaries and **change streams** read it, so change streams need a replica set. |
| **`w=majority`** | A write is confirmed once at least 2 of 3 nodes have it, so it survives a PRIMARY crash. Used in all our scripts. |
| **CAP** | Default is **CP**: in a partition it prefers consistency (only the PRIMARY writes) over availability. |
| **Change stream** | "Tell me when something changes": MongoDB pushes the event, no polling. |
| **Embed vs reference** | Embed what is read together; reference what is shared or large. |

## 2. Data model

| Collection | Content |
|---|---|
| `exercises` | real exercise catalog |
| `users` | the 30 members |
| `workouts` | one document per workout, with exercises and sets **embedded** |
| `notifications` | one per new workout (created by `notificador.py`) |
| `sessions` | when each member's phone was last seen online |

```json
{ "user_name": "Alex Hoffmann", "date": "2026-11-15T20:06:15Z", "type": "pierna", "mode": "fuerza",
  "exercises": [ { "exercise_id": "Barbell_Squat", "name": "Barbell Squat",
                   "sets": [ { "reps": 8, "kg": 60 }, { "reps": 8, "kg": 60 } ] } ],
  "total_kg": 960, "duration_min": 62, "calories_kcal": 410, "rpe": 7 }
```
A HIIT workout in the same collection has `rounds`, `work_sec`, `rest_sec` instead of `sets`.

Design decisions:
1. **Sets embedded** in the workout: always read together.
2. **Catalog referenced** by `exercise_id` (not copied into thousands of workouts). Only `name` is duplicated, on purpose.
3. **`total_kg` precomputed** when saving, so rankings don't sum every set.
4. Web-logged workouts have `manual: true` and no `duration_min`/`rpe`: more flexible schema.

## 3. Critical reflection

**Strengths:** one query returns a whole workout; 10 workout types need no migrations; automatic failover with a few lines of Docker config; change streams made real time simple (no polling code, no broker); aggregation runs analytics inside the database.

**Limitations:**
- **Duplicated data** (`user_name`, exercise `name`) must be kept consistent by the application.
- **Weak joins:** `$lookup` is less efficient than a relational JOIN; very relational domains (invoices, payments) fit SQL better.
- **No enforced schema by default.** A real example from this project: stretching workouts stored `sets` as a number while strength workouts stored it as a list, which crashed the notifier. `$jsonSchema` validation would catch it.
- **Operations burden** when self-hosting. This demo has **no authentication**: fine locally, never in production.
- **SSPL license** (not OSI open source).

| vs. | MongoDB better at | MongoDB worse at |
|---|---|---|
| PostgreSQL / MySQL | nested data, native scaling and failover | JOINs, integrity, complex transactions |
| PostgreSQL + `JSONB` | native replica sets, change streams, sharding | Postgres also stores documents: a serious alternative |
| Redis | persistence, rich queries | sub-millisecond latency (a leaderboard fits Redis) |
| Cassandra | flexible queries, ease of use | massive distributed writes |
| Neo4j | general-purpose documents | deep relationships |

**Fits best:** flexible or hierarchical data, read as whole objects, growing fast, needing high availability.
**Choose something else for:** transactional systems with many relations (PostgreSQL), pure leaderboards (Redis), social graphs (Neo4j).

## 4. Likely questions

- **Why not PostgreSQL with JSONB?** It can store documents too; we chose MongoDB because replica sets with automatic failover, change streams and sharding are native. For a very relational model we would pick PostgreSQL.
- **2 of 3 nodes down?** No majority, no PRIMARY: the set becomes read-only until a node returns.
- **Scale to millions of users?** Sharding: each shard is a replica set, `mongos` routes queries, config servers hold metadata; shard key e.g. `user_id` **hashed**. A bad shard key is the most expensive mistake. *Not implemented here; only explained.*
- **Transactions?** Yes, multi-document ACID on replica sets (since 4.0). We didn't need them: single-document writes are atomic and a workout is one document.
- **Consistency?** Default reads/writes go to the PRIMARY (strong). Reading from secondaries is faster but can be slightly stale.
- **Where is the change stream?** `notificador.py` (`db.workouts.watch(...)`). The projector page polls `notifications`.
- **Is the data real?** Catalog real; members and workouts simulated.
- **Does the web use `estadisticas.py`?** No. That is a terminal report; the web has its own per-member aggregations in `app.py` (`/api/stats`).

**Not implemented:** `$jsonSchema` validation, `explain()` comparison, transactions, time series/TTL, sharding, authentication.
