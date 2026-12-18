# Aplicación Integral de Jerarquía de Memoria, Caché FIFO/LRU, Docker y Cliente Chord (CIE-10: X60–X84)

Proyecto modular en Python desarrollado sobre registros epidemiológicos reales de egresos hospitalarios y mortalidad por lesiones autoinfligidas (CIE-10 `X60–X84`). Integra los servicios de jerarquía de memoria con **`kax`**, la batería factorial de caché (**Sin Caché**, **FIFO** y **LRU** con llaves **SHA-256**), la contenedorización en **Docker** y el cliente HTTP para el **anillo distribuido Chord** (`POST /upload` y `GET /upload/{name}`).

## Estructura del proyecto

```text
proyecto_jerarquia_memoria_x60_x84/
├── app.py                          # Punto de entrada (CLI + menú interactivo + flujo Chord)
├── chord_client.py                 # Cliente HTTP para POST /upload (multipart/binary) y GET /upload/{name}
├── config.py                       # Rutas, URL de Chord, puertos Kax y parámetros experimentales
├── kax_adapter.py                  # Adaptador para la biblioteca Kax + respaldo local
├── comparar_docker.py              # Comparativa estadística Nativo vs. Docker (Wilcoxon)
├── Dockerfile                      # Imagen Docker (python:3.10-slim) lista para Kax y Chord
├── requirements.txt                # Dependencias (pandas, numpy, scipy, requests, kax)
├── servicios/
│   ├── __init__.py
│   ├── jerarquia_memoria.py        # Servicio 1: L1 -> SHM -> Disco -> Nube
│   ├── memoria_compartida.py       # Servicio 2: IPC entre procesos y segmentos dinámicos
│   ├── buffering_pipeline.py       # Servicio 3: Productor-Consumidor y Overflow
│   └── experimento_cache.py        # Batería factorial FIFO/LRU + pruebas estadísticas
├── files/                          # Colocar aquí los 4 archivos CSV locales de prueba
└── store/                          # Resultados JSON/CSV y descargas temporales de Chord
```

## Instalación de dependencias

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
sed -i 's/register(self, /register(/g' .venv/lib/python3.*/site-packages/kax/mem.py
```

## Integración con el anillo Chord (`POST` y `GET`)

El módulo `chord_client.py` implementa los tres métodos de la API del servidor Chord:

| Operación | Endpoint | Parámetros / Cuerpo | Respuesta esperada |
| :--- | :--- | :--- | :--- |
| Subir (Opción A) | `POST /upload` | `multipart/form-data` con campo `file` | `201` con JSON `{"name","size","owner","hops"}` |
| Subir (Opción B) | `POST /upload?name=<nombre>` | Cuerpo crudo (`--data-binary`) | `201` con JSON `{"name","size","owner","hops"}` |
| Descargar | `GET /upload/{name}` | Opcional `?cache=lru`, `?cache=fifo` o `?cache=none` | `200` con bytes + headers `X-Chord-Owner`, `X-Chord-Hops`, `X-Chord-Cache-Hit` |

### 1. Subir los archivos de prueba iniciales al Chord (`POST`)

Reemplaza `http://IP_DEL_NODO:PUERTO` por la dirección del nodo Chord asignado (también puedes configurarlo una sola vez en `config.py` o con `export CHORD_URL=...`):

```bash
python3 -W ignore app.py --subir-inicial --chord-url http://IP_DEL_NODO:PUERTO
```

Si deseas probar la **Opción B** (cuerpo crudo con `?name=`):

```bash
python3 -W ignore app.py --subir-inicial --metodo-upload binary --chord-url http://IP_DEL_NODO:PUERTO
```

### 2. Recibir nombre de archivo, descargar con `GET`, procesar y guardar resultados con `POST`

```bash
python3 -W ignore app.py \
  --archivo Egresos2023_X60_X84.csv \
  --chord-url http://IP_DEL_NODO:PUERTO \
  --cache-chord lru
```

* Descarga `Egresos2023_X60_X84.csv` mediante `GET /upload/Egresos2023_X60_X84.csv?cache=lru`.
* Procesa el archivo y genera `store/resultado_Egresos2023_X60_X84.json` (y `store/resultado_Egresos2023_X60_X84_top_codigos.csv`).
* Sube automáticamente los resultados al anillo Chord mediante `POST /upload`.

### 3. Flujo completo de extremo a extremo con Chord

Ejecuta en un solo comando: **POST inicial** de los CSV de prueba → **GET** por nombre desde Chord → **Batería de caché FIFO/LRU** (o `--todo` para los 3 servicios base) → **POST** de todos los resultados (`.json` y `.csv`) al Chord:

```bash
python3 -W ignore app.py \
  --flujo-chord \
  --experimento-cache \
  --chord-url http://IP_DEL_NODO:PUERTO \
  --cache-chord lru \
  --modo local
```

*(Si los archivos de prueba ya fueron subidos previamente al Chord, agrega `--sin-subir-inicial`.)*

## Ejecución con Docker

```bash
docker build -t proyecto-cache-x60 .

docker run --rm \
  --shm-size=1g \
  --network host \
  -e CHORD_URL=http://IP_DEL_NODO:PUERTO \
  -e CHORD_CACHE=lru \
  -v "$(pwd)/files:/app/files:ro" \
  -v "$(pwd)/store:/app/store" \
  proyecto-cache-x60
```

Para procesar un archivo específico por nombre dentro del contenedor:

```bash
docker run --rm --shm-size=1g --network host \
  -e CHORD_URL=http://IP_DEL_NODO:PUERTO \
  -v "$(pwd)/store:/app/store" \
  proyecto-cache-x60 \
  python3 -W ignore app.py --archivo Egresos2023_X60_X84.csv --cache-chord fifo
```
