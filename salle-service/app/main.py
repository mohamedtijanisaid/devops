from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer, KafkaProducer
import threading, json
import psycopg2
from psycopg2.extras import RealDictCursor
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel

app = FastAPI()

# ── CORS: autoriser ton frontend (et autres) à appeler l’API ───────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],         # ou ["http://localhost:8080"] pour restreindre
    allow_credentials=True,
    allow_methods=["*"],         # GET, POST, PUT, DELETE…
    allow_headers=["*"],         # tous les headers
)

Instrumentator().instrument(app).expose(app)

# Connexion PostgreSQL
def get_db_connection():
    return psycopg2.connect(
        dbname="reservations",
        user="postgres",
        password="1234",
        host="postgres-db",
        cursor_factory=RealDictCursor
    )

# Modèle Pydantic pour Salle
class Salle(BaseModel):
    nom: str
    capacite: int
    disponible: bool

# Consumer Kafka pour reservation_created
def start_salle_consumer():
    consumer = KafkaConsumer(
        "reservation_created",
        bootstrap_servers='kafka:9092',
        group_id="salle-service-group",
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    print("🎧 Kafka consumer actif dans salle-service…")
    for msg in consumer:
        data = msg.value
        sid = data["salle_id"]
        print(f"📩 Réservation pour salle {sid}, mise à jour dispo=false")
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("UPDATE salles SET disponible=false WHERE id=%s", (sid,))
        conn.commit()
        cur.close()
        conn.close()

# Lancer le consommateur Kafka au démarrage
@app.on_event("startup")
def launch_consumer():
    thread = threading.Thread(target=start_salle_consumer, daemon=True)
    thread.start()

# Endpoint GET pour lister les salles
@app.get("/salles")
def list_salles():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM salles")
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows

# Endpoint POST pour créer une salle
@app.post("/salles")
def create_salle(salle: Salle):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO salles (nom, capacite, disponible) VALUES (%s, %s, %s) RETURNING *",
        (salle.nom, salle.capacite, salle.disponible)
    )
    new_salle = cur.fetchone()
    conn.commit()
    cur.close()
    conn.close()
    return {"message": f"Salle '{new_salle['nom']}' créée avec succès!"}
