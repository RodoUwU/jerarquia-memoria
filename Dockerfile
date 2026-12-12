# Imagen base oficial con Python 3.10 en Linux (versión recomendada por la biblioteca kax)
FROM python:3.10-slim

# Evita archivos .pyc y muestra los prints en tiempo real en la terminal
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Carpeta de trabajo dentro del contenedor
WORKDIR /app

# Instalamos dependencias del proyecto primero (aprovecha caché de capas de Docker)
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt \
    && sed -i 's/register(self, /register(/g' /usr/local/lib/python3.10/site-packages/kax/mem.py || true

# Copiamos el código de la aplicación
COPY config.py kax_adapter.py app.py ./
COPY servicios/ ./servicios/

# Carpetas donde se montarán los CSV (files) y los resultados (store)
RUN mkdir -p /app/files /app/store

# Comando por defecto: ejecuta la batería de experimentos de caché con salida limpia
CMD ["python3", "-W", "ignore", "-c", "from kax_adapter import KaxManager; from servicios.experimento_cache import ejecutar_bateria_experimentos_cache; mgr = KaxManager(modo='auto'); ejecutar_bateria_experimentos_cache(mgr); mgr.limpiar_todo()"]
