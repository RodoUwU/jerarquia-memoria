"""
config.py
=========
Archivo de configuración central de la aplicación.
Aquí puedes ajustar las rutas de tus archivos CSV, los puertos del servidor Kax,
los parámetros de los experimentos de caché y la URL del nodo Chord.
"""

import os
from pathlib import Path

# ==============================================================================
# 1. RUTAS DE CARPETAS (Consumo de archivos y Almacenamiento de resultados)
# ==============================================================================
BASE_DIR = Path(__file__).resolve().parent

# Carpeta donde se colocan los 4 archivos CSV locales de prueba
FILES_DIR = BASE_DIR / "files"

# Carpeta donde se guardan los reportes JSON/CSV y archivos descargados de Chord
STORE_DIR = BASE_DIR / "store"
CHORD_DOWNLOAD_DIR = STORE_DIR / "chord_downloads"

# Nombres esperados de los archivos CSV del proyecto X60-X84
ARCHIVOS_EGRESOS = [
    "Egresos2023_X60_X84.csv",
    "Egresos2024_X60_X84.csv",
    "Egresos2025_X60_X84.csv",
]
ARCHIVO_MORTALIDAD = "mortality_suicidios_X60_X84.csv"
TODOS_LOS_CSV = ARCHIVOS_EGRESOS + [ARCHIVO_MORTALIDAD]

# ==============================================================================
# 2. CONFIGURACIÓN DEL ANILLO DISTRIBUIDO CHORD (HTTP POST / GET)
# ==============================================================================
# Cambia esta URL (o exporta la variable de entorno CHORD_URL) por la IP y puerto
# del nodo de entrada del anillo Chord que te indique tu profesor.
CHORD_BASE_URL = os.getenv("CHORD_URL", "http://localhost:8000")

# Política de caché opcional para GET /upload/{name}?cache=...
# Valores válidos: "", "lru", "fifo", "none" (vacío usa CACHE_POLICY por defecto del nodo)
CHORD_CACHE_POLICY = os.getenv("CHORD_CACHE", "")

# Método de carga para POST /upload:
#   - "multipart": Opción A (multipart/form-data con campo 'file')
#   - "binary":    Opción B (cuerpo crudo con ?name=<nombre>)
CHORD_UPLOAD_METHOD = os.getenv("CHORD_UPLOAD_METHOD", "multipart")

# Tiempo máximo de espera por petición HTTP (segundos)
CHORD_TIMEOUT_SEG = int(os.getenv("CHORD_TIMEOUT", "120"))

# ==============================================================================
# 3. CONFIGURACIÓN DEL SERVIDOR DE LA BIBLIOTECA KAX (Requiere VPN institucional)
# ==============================================================================
KAX_HOST = "148.247.201.144"
KAX_REGISTRY_PORT = 5061
KAX_STORAGE_PORT = 5071
KAX_BROKER_PORT = 1881

KAX_CONFIG = {
    "registry_url": f"http://{KAX_HOST}:{KAX_REGISTRY_PORT}/api",
    "storage_url": f"http://{KAX_HOST}:{KAX_STORAGE_PORT}/api",
    "broker": KAX_HOST,
    "port": KAX_BROKER_PORT,
    "workers": 1,
    "chunk_size": 2,
}

# ==============================================================================
# 4. PARÁMETROS DE JERARQUÍA DE MEMORIA, BUFFERING Y EXPERIMENTOS DE CACHÉ
# ==============================================================================
L1_CACHE_CAPACIDAD = 8

BUFFER_CAPACIDAD_MAX = 5
LOTE_TAMANO_FILAS = 2500
MAX_LOTES_DEMO = 16
TASA_PRODUCTOR_SEG = 0.015
TASA_CONSUMIDOR_EQUILIBRADO = 0.015
TASA_CONSUMIDOR_LENTO = 0.080

# Parámetros de la batería factorial FIFO/LRU (servicios/experimento_cache.py)
EXP_CAPACIDADES_CACHE = [2, 8, 32]
EXP_CARGAS_TRABAJO = [1_000, 10_000, 100_000]
EXP_ESCALA_EXPONENCIAL = 8.0
EXP_REPETICIONES = 5


def asegurar_carpetas() -> None:
    """Crea las carpetas files/, store/ y store/chord_downloads/ si no existen."""
    FILES_DIR.mkdir(parents=True, exist_ok=True)
    STORE_DIR.mkdir(parents=True, exist_ok=True)
    CHORD_DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
