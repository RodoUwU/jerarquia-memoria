# Guía Paso a Paso para Principiantes en Visual Studio Code

Esta guía te explica **desde cero** qué necesitas instalar y qué comandos escribir para ejecutar tu aplicación de **Jerarquía de Memoria, Memoria Compartida y Buffering** con tus archivos CSV (`X60–X84`) y la biblioteca institucional **`kax`**.

---

## 1. ¿Qué programas necesitas instalar?

Según el documento de la biblioteca (`NUEVO DOC BIBLIOTECA.pdf`), `kax` funciona en **Linux (recomendado: Ubuntu)** con **Python 3.10**.

### Si usas Windows (lo más común)
Como ya tienes **Visual Studio Code**, solo necesitas activar Ubuntu dentro de Windows usando **WSL** (Subsistema de Windows para Linux):

1. Abre **PowerShell como Administrador** (clic derecho en el menú Inicio → *Terminal (Administrador)*) y escribe:
   ```powershell
   wsl --install -d Ubuntu
   ```
2. Reinicia tu computadora cuando te lo pida. Al reiniciar se abrirá una ventana de Ubuntu pidiéndote crear un **nombre de usuario** y una **contraseña** (escríbela aunque no se vean los caracteres y presiona Enter).
3. Abre **Visual Studio Code**, ve al ícono de **Extensiones** (los 4 cuadritos a la izquierda o `Ctrl + Shift + X`) e instala estas 2 extensiones gratuitas de Microsoft:
   - **WSL** (de Microsoft)
   - **Python** (de Microsoft)

### Si ya usas Linux (Ubuntu)
Solo instala la extensión **Python** (de Microsoft) en Visual Studio Code.

---

## 2. Preparar el proyecto y tus archivos CSV

1. **Descomprime** el archivo `proyecto_jerarquia_memoria_x60_x84.zip` en una carpeta fácil de encontrar (por ejemplo, en tu Escritorio o en tu carpeta de Documentos).
2. Dentro de la carpeta descomprimida verás una subcarpeta llamada **`files/`**.
3. **Copia tus 4 archivos CSV** dentro de `files/`:
   - `Egresos2023_X60_X84.csv`
   - `Egresos2024_X60_X84.csv`
   - `Egresos2025_X60_X84.csv`
   - `mortality_suicidios_X60_X84.csv`

> **Nota:** Los 4 archivos juntos pesan ~61 MB, muy por debajo de la memoria RAM disponible, cumpliendo el requisito del documento de la biblioteca.

---

## 3. Abrir el proyecto en Visual Studio Code (con Ubuntu/WSL)

1. Abre **Visual Studio Code**.
2. Si estás en Windows, haz clic en el **botón azul de la esquina inferior izquierda** (`><`) y elige **"Reopen Folder in WSL"** (o **"Connect to WSL"** → *File → Open Folder* y selecciona la carpeta `proyecto_jerarquia_memoria_x60_x84`).
3. Abre la terminal integrada de VS Code presionando **`Ctrl + Ñ`** (o menú superior: **Terminal → New Terminal**). Verás que el prompt ahora dice algo como `usuario@pc:~/...$`.

---

## 4. Instalar Python 3.10, crear entorno virtual e instalar `kax`

En la terminal de VS Code (dentro de Ubuntu/WSL), ejecuta estos comandos uno por uno:

```bash
# 1. Verifica si ya tienes Python 3.10 (si dice "command not found", instálalo con el paso siguiente)
python3 --version
```

Si tu Ubuntu tiene otra versión o no tiene `venv`, instala lo necesario:
```bash
sudo apt update
sudo apt install -y python3 python3-pip python3-venv
```

Ahora crea un **entorno virtual** (es una cajita aislada para que las librerías de este proyecto no choquen con otras):
```bash
python3 -m venv .venv
source .venv/bin/activate
```
*(Verás que aparece `(.venv)` al principio de tu terminal).*

Ahora instala las dependencias (incluyendo **`kax`**):
```bash
pip install --upgrade pip
pip install -r requirements.txt
```

---

## 5. Conectar tu VPN institucional y elegir puerto

1. **Conecta tu VPN institucional** antes de ejecutar el programa en modo `kax`.
2. Abre el archivo **`config.py`** en VS Code y revisa los puertos:
   - `KAX_HOST = "148.247.201.144"`
   - `KAX_REGISTRY_PORT = 5061` (rango permitido: `5061` a `5069`)
   - `KAX_STORAGE_PORT = 5071` (rango permitido: `5071` a `5079`)
   - `KAX_BROKER_PORT = 1881` (rango permitido: `1881` a `1889`)
   - *Tip:* Si al correr el programa un puerto está ocupado, cambia el último dígito en los tres puertos (por ejemplo `5062`, `5072`, `1882`) y guarda con `Ctrl + S`.

---

## 6. Ejecutar la aplicación

En la terminal de VS Code (con `(.venv)` activo):

- **Opción A — Menú interactivo (recomendado para aprender y mostrar en clase):**
  ```bash
  python3 app.py
  ```
- **Opción B — Correr los 3 servicios de golpe con la biblioteca Kax real (VPN activo):**
  ```bash
  python3 app.py --todo --modo kax
  ```
- **Opción C — Probar sin VPN (modo local de respaldo):**
  ```bash
  python3 app.py --todo --modo local
  ```

---

## 7. ¿Dónde ver los resultados generados?

Al terminar la ejecución, abre la carpeta **`store/`** en el explorador izquierdo de VS Code. Encontrarás:
- `resumen_egresos_x60_x84_shm.json` (estadísticas calculadas por el proceso analizador desde memoria compartida).
- `reporte_buffering_x60_x84.json` (métricas del Productor-Consumidor en escenario equilibrado y escenario de overflow).
- `reporte_integral_jerarquia_memoria.json` (reporte consolidado de los temas 5.2, 5.3 y 5.4 con latencias, hit/miss rate y conteos reales).
