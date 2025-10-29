# salle-service/app/database.py
import os
import psycopg2
from psycopg2.extras import RealDictCursor

def get_db_connection():
    return psycopg2.connect(
        dbname    = os.getenv("DATABASE_NAME", "reservations"),
        user      = os.getenv("DATABASE_USER", "postgres"),
        password  = os.getenv("DATABASE_PASSWORD", "1234"),
        host      = os.getenv("DATABASE_HOST", "postgres-db"),
        cursor_factory=RealDictCursor
    )

    