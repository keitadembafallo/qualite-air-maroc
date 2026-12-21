# Image de l'application : collecte, chargement PostgreSQL et tableau de bord Streamlit.
FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY config.py db.py forecast.py collect_air_quality.py load_to_postgres.py ./
COPY sql/ sql/
COPY app/ app/

# Utilisateur sans privilèges
RUN useradd --create-home appuser && mkdir -p data && chown appuser data
USER appuser

EXPOSE 8501
CMD ["streamlit", "run", "app/dashboard.py", "--server.port", "8501", "--server.address", "0.0.0.0"]
