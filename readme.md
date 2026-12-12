# Aplicación Integral de Gestión de la Jerarquía de Memoria, Caché FIFO/LRU y Contenedorización Docker (CIE-10: X60–X84)

Proyecto modular en Python desarrollado sobre registros epidemiológicos reales de egresos hospitalarios y mortalidad por lesiones autoinfligidas (CIE-10 `X60–X84`) utilizando la biblioteca institucional **`kax`**. Integra tres servicios base de jerarquía de memoria, una batería factorial de experimentos de reemplazo de caché (**Sin Caché**, **FIFO** y **LRU** con llaves **SHA-256**) y una arquitectura contenerizada en **Docker** para evaluar el impacto de la contenedorización frente a la ejecución nativa.

## Componentes principales

1. **Jerarquía de Memoria (`servicios/jerarquia_memoria.py`):** Caché L1 LRU (localidad temporal y *prefetching* espacial), memoria compartida local (`kax`), disco local y almacenamiento en memoria en la nube (`kax`).
2. **Memoria Compartida e IPC (`servicios/memoria_compartida.py`):** comunicación entre procesos (`multiprocessing.Process` + `Lock`) sin duplicar lecturas de disco y manejo de segmentos dinámicos locales y en la nube.
3. **Buffering Productor-Consumidor (`servicios/buffering_pipeline.py`):** lectura por bloques (*chunks*) de `mortality_suicidios_X60_X84.csv` con buffer acotado y comparación de flujo equilibrado frente a escenarios de *overflow*.
4. **Experimentos Factoriales de Caché (`servicios/experimento_cache.py`):** evaluación de 21 combinaciones (**Sin Caché**, **FIFO** y **LRU** × capacidades `2`, `8` y `32` slots × cargas de `1,000`, `10,000` y `100,000` peticiones con distribución exponencial), 5 repeticiones por combinación (`105` corridas por entorno, `210` en total), pruebas de Friedman y Wilcoxon, y medición de *overhead* de `SHA-256`.
5. **Contenedorización y Comparativa (`Dockerfile` y `comparar_docker.py`):** empaquetado de la aplicación en un contenedor Linux ligero (`python:3.10-slim`) con soporte de memoria compartida POSIX y comparación estadística pareada (Wilcoxon) entre ejecución nativa y contenerizada.

## Estructura del proyecto

```text
proyecto_jerarquia_memoria_x60_x84/
├── app.py                          # Punto de entrada (menú interactivo y CLI)
├── config.py                       # Rutas, puertos del servidor Kax y parámetros experimentales
├── kax_adapter.py                  # Adaptador para la biblioteca Kax + respaldo local
├── comparar_docker.py              # Comparativa estadística Nativo vs. Docker (Wilcoxon)
├── Dockerfile                      # Definición del contenedor Docker (python:3.10-slim)
├── requirements.txt                # Dependencias (pandas, numpy, scipy, kax)
├── servicios/
│   ├── __init__.py
│   ├── jerarquia_memoria.py        # Servicio 1: L1 -> SHM -> Disco -> Nube
│   ├── memoria_compartida.py       # Servicio 2: IPC entre procesos y segmentos dinámicos
│   ├── buffering_pipeline.py       # Servicio 3: Productor-Consumidor y Overflow
│   └── experimento_cache.py        # Batería factorial FIFO/LRU + pruebas estadísticas
├── files/                          # Colocar aquí los 4 archivos CSV (montados en Docker)
└── store/                          # Reportes JSON y CSV generados al ejecutar
```

## Requisitos previos

* **Sistema operativo:** Linux (Ubuntu) o Windows 10/11 con **WSL 2 (Ubuntu)** instalado.
* **Editor:** Visual Studio Code con las extensiones oficiales de Microsoft **WSL** y **Python**.
* **Contenedores:** **Docker Desktop** con la integración de WSL 2 habilitada para la distribución de Ubuntu.
* **Red:** VPN institucional activo para conectarse al servidor `kax` (`148.247.201.144`).
* **Archivos de datos:** copiar los 4 CSV dentro de la carpeta `files/`:
  * `Egresos2023_X60_X84.csv`
  * `Egresos2024_X60_X84.csv`
  * `Egresos2025_X60_X84.csv`
  * `mortality_suicidios_X60_X84.csv`

## Cómo abrir el proyecto en Visual Studio Code (WSL / Ubuntu)

1. Haz clic en el botón azul de la esquina inferior izquierda de VS Code (`><`) y elige **Connect to WSL** (espera a que muestre **`WSL: Ubuntu`**).
2. Ve a **File → Open Folder** (no hagas clic en *Show Local*).
3. En la barra de ruta escribe `/mnt/c/Users/` y navega hasta la carpeta `proyecto_jerarquia_memoria_x60_x84`, luego haz clic en **OK**.
4. Abre la terminal integrada (**Terminal → New Terminal**) y confirma que el *prompt* termine en `$` (Ubuntu) y no en `PS C:\...>`.

## Instalación de dependencias (entorno nativo, primera vez)

Ejecuta estos comandos en la terminal de Ubuntu dentro de VS Code:

```bash
sudo apt update
sudo apt install -y python3 python3-pip python3-venv
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### Ajuste de compatibilidad de `kax` (solo la primera vez)

Si al instalar `kax` aparece un error `NameError: name 'self' is not defined` en `kax/mem.py`, corrígelo con este comando:

```bash
sed -i 's/register(self, /register(/g' .venv/lib/python3.*/site-packages/kax/mem.py
```

*(En la imagen de Docker este parche ya se aplica automáticamente dentro del `Dockerfile`.)*

## Configuración de puertos del servidor `kax`

En `config.py` están configurados los puertos del servidor institucional (`148.247.201.144`):

| Servicio | Variable en `config.py` | Puerto por defecto | Rango disponible |
| :--- | :--- | :--- | :--- |
| Control de metadata | `KAX_REGISTRY_PORT` | `5061` | `5061–5069` |
| Almacenamiento | `KAX_STORAGE_PORT` | `5071` | `5071–5079` |
| Broker Pub/Sub | `KAX_BROKER_PORT` | `1881` | `1881–1889` |

Si algún puerto está ocupado, cambia el último dígito en los tres puertos por igual (por ejemplo: `5062`, `5072` y `1882`) y guarda el archivo.

## Ejecución de los servicios base (nativo)

Asegúrate de tener el **VPN institucional conectado** y el entorno virtual activo (`source .venv/bin/activate`):

* **Ejecutar los 3 servicios completos con `kax`:**

  ```bash
  python3 -W ignore app.py --todo --modo kax
  ```

* **Abrir el menú interactivo paso a paso:**

  ```bash
  python3 -W ignore app.py
  ```

  * Opción `1`: Jerarquía de Memoria (L1 → SHM → Disco → Nube)
  * Opción `2`: Memoria Compartida e IPC entre Procesos
  * Opción `3`: Buffering Productor-Consumidor y Overflow
  * Opción `4`: Ejecutar los 3 servicios completos y generar el reporte consolidado
  * Opción `5`: Cambiar entre modo `kax`, `local` o `auto`

* **Ejecutar en modo local sin VPN:**

  ```bash
  python3 -W ignore app.py --todo --modo local
  ```

## Ejecución de la batería de experimentos de caché FIFO/LRU (nativo)

Para correr las 21 combinaciones factoriales (`105` corridas) directamente en WSL/Ubuntu y respaldar los resultados como referencia nativa:

```bash
python3 -W ignore -c "from kax_adapter import KaxManager; from servicios.experimento_cache import ejecutar_bateria_experimentos_cache; mgr = KaxManager(modo='auto'); ejecutar_bateria_experimentos_cache(mgr); mgr.limpiar_todo()"
cp store/resultados_experimento_cache.json store/resultados_nativo.json
```

## Ejecución contenerizada con Docker

Toda la aplicación de cliente y los módulos de experimentación corren en un **único contenedor** (`python:3.10-slim`), ya que la comunicación con el servidor remoto `kax` es externa y la memoria compartida POSIX (`/dev/shm`) se gestiona dentro del mismo espacio de procesos.

### 1. Construir la imagen Docker

Desde la raíz del proyecto (`proyecto_jerarquia_memoria_x60_x84/`):

```bash
docker build -t proyecto-cache-x60 .
```

### 2. Ejecutar la batería de experimentos dentro del contenedor

```bash
docker run --rm \
  --shm-size=1g \
  --network host \
  -v "$(pwd)/files:/app/files:ro" \
  -v "$(pwd)/store:/app/store" \
  proyecto-cache-x60
```

* `--shm-size=1g`: amplía `/dev/shm` de los 64 MB por defecto de Docker a 1 GB para soportar los segmentos de memoria compartida POSIX sin fallos de espacio.
* `--network host`: permite que el contenedor reutilice la red del host (y la conexión VPN institucional) para comunicarse con el servidor `kax`.
* `-v "$(pwd)/files:/app/files:ro"`: monta los 4 archivos CSV en modo solo lectura sin duplicarlos dentro de la imagen.
* `-v "$(pwd)/store:/app/store"`: persiste en el host los resultados JSON y CSV generados por el contenedor.

Al terminar la ejecución en Docker, guarda una copia de los resultados para la comparativa:

```bash
cp store/resultados_experimento_cache.json store/resultados_docker.json
```

*(Opcional)* Para ejecutar `app.py` completo dentro del contenedor en lugar de la batería de caché:

```bash
docker run --rm --shm-size=1g --network host \
  -v "$(pwd)/files:/app/files:ro" \
  -v "$(pwd)/store:/app/store" \
  proyecto-cache-x60 python3 -W ignore app.py --todo --modo kax
```

## Comparativa estadística: Nativo vs. Docker

Una vez que existan `store/resultados_nativo.json` y `store/resultados_docker.json`, ejecuta el script comparativo en tu entorno virtual:

```bash
python3 comparar_docker.py
```

El script imprime en consola la tabla comparativa de las 21 combinaciones, calcula el *overhead* porcentual de Docker, aplica la prueba pareada de **Wilcoxon** y guarda el resultado consolidado en `store/comparacion_nativo_vs_docker.json`.

## Resultados generados en `store/`

Al finalizar las ejecuciones, el sistema libera automáticamente los segmentos de memoria compartida (`removeShm` y `removeShmFromCloud`) y almacena los archivos de salida en `store/`:

| Archivo | Descripción |
| :--- | :--- |
| `store/resumen_egresos_x60_x84_shm.json` | Estadísticas de egresos 2023–2025 calculadas por el proceso hijo desde memoria compartida. |
| `store/reporte_buffering_x60_x84.json` | Métricas del Productor-Consumidor en escenario equilibrado y escenario de *overflow*. |
| `store/reporte_integral_jerarquia_memoria.json` | Consolidado de los tres servicios base con latencias, *hit rate*, conteos IPC y *throughput*. |
| `store/resultados_experimento_cache.json` | Resumen de las 21 combinaciones de caché (promedios, medianas, *overhead* SHA-256, Friedman y Wilcoxon). |
| `store/corridas_experimento_cache.csv` | Registro detallado de las 105 corridas individuales de la última ejecución. |
| `store/resultados_nativo.json` | Copia de los resultados de la batería ejecutada de forma nativa en WSL/Ubuntu. |
| `store/resultados_docker.json` | Copia de los resultados de la batería ejecutada dentro del contenedor Docker. |
| `store/comparacion_nativo_vs_docker.json` | Tabla comparativa de *overhead* (%) y resultado de la prueba pareada de Wilcoxon Nativo vs. Docker. |