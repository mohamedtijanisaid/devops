from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from kafka import KafkaConsumer
import threading, json, time
import psycopg2
from psycopg2.extras import RealDictCursor
from prometheus_fastapi_instrumentator import Instrumentator

app = FastAPI()

# ── CORS ─────────────────────────────────────────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Prometheus ──────────────────────────────────────
Instrumentator().instrument(app).expose(app)

# ── Connexion PostgreSQL ─────────────────────────────
def get_db_connection():
    return psycopg2.connect(
        dbname="reservations",
        user="postgres",
        password="1234",
        host="postgres-db",
        cursor_factory=RealDictCursor
    )

# ── Modèle de réservation ────────────────────────────
class Reservation(BaseModel):
    user_id: int
    salle_id: int
    date: str

# ── Créer une réservation ────────────────────────────
def create_reservation(res: Reservation):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO reservations (user_id, salle_id, date) VALUES (%s, %s, %s) RETURNING *",
        (res.user_id, res.salle_id, res.date)
    )
    new_res = cur.fetchone()
    cur.execute("UPDATE salles SET disponible = FALSE WHERE id = %s", (res.salle_id,))
    conn.commit()
    cur.close()
    conn.close()
    return new_res

# ── Salle disponible ─────────────────────────────────
def get_available_salle_id():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT id FROM salles WHERE disponible = TRUE LIMIT 1")
    row = cur.fetchone()
    cur.close()
    conn.close()
    return row["id"] if row else None

# ── Endpoints API ────────────────────────────────────
@app.post("/reservations")
def api_create_reservation(res: Reservation):
    return create_reservation(res)

@app.get("/reservations")
def get_all_reservations():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM reservations")
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows

# ── Kafka Consumer avec retry ────────────────────────
def start_kafka_consumer():
    print("🚀 start_kafka_consumer()", flush=True)

    # 🔁 Boucle d'attente jusqu'à ce que Kafka soit prêt
    while True:
        try:
            consumer = KafkaConsumer(
                "user_created",
                bootstrap_servers='kafka:9092',
                group_id="reservation-group",
                auto_offset_reset='earliest',
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            print("🎧 Kafka consumer actif dans reservation-service", flush=True)
            break
        except Exception as e:
            print("⏳ Kafka non prêt, tentative dans 3 secondes...", flush=True)
            time.sleep(3)

    for message in consumer:
        data = message.value
        print(f"📩 Message reçu : {data}", flush=True)
        salle_id = get_available_salle_id()
        if not salle_id:
            print("⚠️ Aucune salle disponible", flush=True)
            continue
        res = Reservation(user_id=data["user_id"], salle_id=salle_id, date="2025-05-01")
        try:
            create_reservation(res)
            print(f"✅ Réservation pour user {data['user_id']} salle {salle_id}", flush=True)
        except Exception as e:
            print("❌ Erreur :", e, flush=True)

# ── Lancer le consumer Kafka au démarrage ───────────
@app.on_event("startup")
def launch_consumer():
    print("⚙️ launch_consumer()", flush=True)
    thread = threading.Thread(target=start_kafka_consumer, daemon=True)
    thread.start()
