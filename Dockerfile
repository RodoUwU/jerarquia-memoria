# Imagen base oficial con Python 3.10 en Linux (versión recomendada por la biblioteca kax)
FROM python:3.10-slim

# Evita archivos .pyc, muestra prints en tiempo real y define defaults para Chord
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    CHORD_URL=http://localhost:8000 \
    CHORD_CACHE="" \
    CHORD_UPLOAD_METHOD=multipart

# Carpeta de trabajo dentro del contenedor
WORKDIR /app

# Instalamos dependencias del proyecto primero (aprovecha caché de capas de Docker)
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt \
    && sed -i 's/register(self, /register(/g' /usr/local/lib/python3.10/site-packages/kax/mem.py || true

# Copiamos el código de la aplicación y el cliente Chord
COPY config.py kax_adapter.py chord_client.py app.py comparar_docker.py ./
COPY servicios/ ./servicios/

# Carpetas donde se montarán los CSV (files) y los resultados (store)
RUN mkdir -p /app/files /app/store

# Comando por defecto: ejecuta el flujo completo con Chord (POST inicial -> GET -> Experimento Caché -> POST resultados)
CMD ["python3", "-W", "ignore", "app.py", "--flujo-chord", "--experimento-cache", "--modo", "auto"]
