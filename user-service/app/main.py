from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from kafka import KafkaProducer
import json

# Prometheus
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

app = FastAPI()

# ── CORS ─────────────────────────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

Instrumentator().instrument(app).expose(app)

# Variables globales
producer = None
users_db: list = []

# Schéma utilisateur
class User(BaseModel):
    id: int
    name: str

# Initialisation Kafka au démarrage
@app.on_event("startup")
def startup_event():
    global producer
    producer = KafkaProducer(
        bootstrap_servers='kafka:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("✅ KafkaProducer prêt")

@app.post("/users")
def create_user(user: User):
    users_db.append(user)
    if producer:
        producer.send("user_created", {
            "user_id": user.id,
            "name": user.name
        })
    return {"message": f"Utilisateur {user.name} créé et publié sur Kafka"}

@app.get("/users")
def list_users():
    return users_db

@app.get("/metrics")
def metrics():
    data = generate_latest()
    return Response(content=data, media_type=CONTENT_TYPE_LATEST)
