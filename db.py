"""Connexion PostgreSQL à partir des variables d'environnement (fichier .env)."""

import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

ROOT = Path(__file__).parent
load_dotenv(ROOT / ".env")


def connect(role="admin"):
    """role="admin" : propriétaire du schéma (chargement) ; role="dashboard" : lecture seule."""
    if role == "dashboard":
        user, password = os.environ["DASHBOARD_DB_USER"], os.environ["DASHBOARD_DB_PASSWORD"]
    else:
        user, password = os.environ["POSTGRES_USER"], os.environ["POSTGRES_PASSWORD"]
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=user,
        password=password,
        connect_timeout=5,
    )
