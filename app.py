"""
app.py
======
Punto de entrada principal de la Aplicación Integral de Gestión de la Jerarquía
de Memoria (datos CIE-10: X60–X84), ahora integrada con el anillo distribuido Chord
mediante HTTP POST y GET.

Modos de uso desde la terminal:
  1. Subir los archivos de prueba iniciales al Chord (POST /upload):
        python3 app.py --subir-inicial --chord-url http://localhost:8000

  2. Recibir nombre(s) de archivo, descargarlos del Chord (GET /upload/{name}),
     procesarlos y guardar los resultados en el Chord (POST /upload):
        python3 app.py --archivo Egresos2023_X60_X84.csv --chord-url http://localhost:8000 --cache-chord lru

  3. Flujo completo de extremo a extremo con Chord (POST inicial -> GET -> Experimento Caché -> POST resultados):
        python3 app.py --flujo-chord --experimento-cache --chord-url http://localhost:8000 --modo local

  4. Flujo completo con los 3 servicios base + Chord:
        python3 app.py --flujo-chord --todo --chord-url http://localhost:8000 --modo local

  5. Modo interactivo (menú en consola):
        python3 app.py
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

import config
import servicios.buffering_pipeline as mod_buffering
import servicios.experimento_cache as mod_cache
import servicios.jerarquia_memoria as mod_jerarquia
import servicios.memoria_compartida as mod_shm
from chord_client import ChordClient
from config import (
    ARCHIVO_MORTALIDAD,
    ARCHIVOS_EGRESOS,
    CHORD_BASE_URL,
    CHORD_CACHE_POLICY,
    CHORD_DOWNLOAD_DIR,
    CHORD_UPLOAD_METHOD,
    FILES_DIR,
    STORE_DIR,
    TODOS_LOS_CSV,
    asegurar_carpetas,
)
from kax_adapter import KaxManager


def _fijar_carpeta_entrada(carpeta: Path) -> None:
    """Apunta FILES_DIR en todos los servicios a `carpeta` (por ejemplo, descargas desde Chord)."""
    config.FILES_DIR = carpeta
    mod_jerarquia.FILES_DIR = carpeta
    mod_shm.FILES_DIR = carpeta
    mod_buffering.FILES_DIR = carpeta
    mod_cache.FILES_DIR = carpeta


def verificar_archivos_csv(carpeta: Path = FILES_DIR) -> bool:
    """Comprueba que los 4 archivos CSV estén disponibles en `carpeta`."""
    faltantes = [nombre for nombre in TODOS_LOS_CSV if not (carpeta / nombre).exists()]
    if faltantes:
        print(f"\n[ATENCIÓN] Faltan los siguientes archivos CSV en '{carpeta}':")
        for f in faltantes:
            print(f"   - {f}")
        return False
    return True


# ==============================================================================
# FUNCIONES DE INTEGRACIÓN CON EL ANILLO CHORD (POST / GET)
# ==============================================================================
def subir_archivos_prueba_a_chord(
    cliente: ChordClient,
    nombres: Optional[List[str]] = None,
    metodo_upload: str = CHORD_UPLOAD_METHOD,
) -> List[Dict[str, Any]]:
    """Paso 1: Sube los archivos de prueba locales de `files/` al Chord con POST /upload."""
    lista = nombres or TODOS_LOS_CSV
    rutas: List[Path] = []
    for nombre in lista:
        ruta = FILES_DIR / nombre
        if not ruta.exists():
            raise FileNotFoundError(
                f"No se encontró '{nombre}' en {FILES_DIR}. Coloca los CSV de prueba en files/."
            )
        rutas.append(ruta)

    print("\n" + "=" * 72)
    print(f" [CHORD] SUBIDA INICIAL DE ARCHIVOS DE PRUEBA (POST /upload — {metodo_upload})")
    print(f" Nodo Chord: {cliente.base_url}")
    print("=" * 72)
    return cliente.subir_lote(rutas, metodo=metodo_upload)


def procesar_archivo_desde_chord(
    cliente: ChordClient,
    nombre_archivo: str,
    cache: Optional[str] = None,
    metodo_upload: str = CHORD_UPLOAD_METHOD,
) -> Dict[str, Any]:
    """
    Paso 2 y 3 (por archivo individual):
      - Recibe el nombre de un archivo.
      - Lo recupera del Chord con GET /upload/{name}[?cache=...].
      - Analiza su estructura y estadísticas epidemiológicas (X60–X84).
      - Guarda los resultados en JSON y CSV localmente en store/ y los sube al Chord con POST /upload.
    """
    print("\n" + "=" * 72)
    print(f" [CHORD] RECUPERANDO Y PROCESANDO: {nombre_archivo}")
    print(f" Nodo: {cliente.base_url} | Política caché: {cache or 'default (CACHE_POLICY)'}")
    print("=" * 72)

    destino_local = CHORD_DOWNLOAD_DIR / Path(nombre_archivo).name
    info_get = cliente.descargar_archivo(
        nombre=nombre_archivo,
        cache=cache,
        ruta_destino=destino_local,
    )
    print(
        f"  [GET  {info_get['status_code']}] {info_get['name']} ({info_get['size']:,} bytes) -> "
        f"owner={info_get['owner']}, hops={info_get['hops']}, "
        f"cache_hit={info_get['cache_hit']}, tiempo={info_get['latencia_ms']} ms"
    )

    contenido_bytes: bytes = info_get["contenido"]
    sha256_hex = hashlib.sha256(contenido_bytes).hexdigest()

    # Análisis del archivo (CSV si es tabular; si no, resumen binario/texto)
    stem = Path(nombre_archivo).stem
    resumen_analisis: Dict[str, Any] = {
        "archivo_entrada": nombre_archivo,
        "fecha_procesamiento": datetime.now().isoformat(timespec="seconds"),
        "tamano_bytes": info_get["size"],
        "sha256": sha256_hex,
        "chord_get": {k: v for k, v in info_get.items() if k != "contenido"},
    }

    ruta_res_csv: Optional[Path] = None
    if Path(nombre_archivo).suffix.lower() == ".csv":
        df = pd.read_csv(destino_local, low_memory=False)
        resumen_analisis["total_filas"] = int(len(df))
        resumen_analisis["total_columnas"] = int(len(df.columns))
        resumen_analisis["columnas"] = list(df.columns)
        resumen_analisis["valores_nulos_por_columna"] = {
            str(col): int(df[col].isna().sum()) for col in df.columns
        }

        # Detecta columna diagnóstica CIE-10 si existe en los datasets X60–X84
        col_cie = next(
            (c for c in df.columns if c.upper() in ("AFECPRIN", "CAUSA_DEF", "CIE10", "DIAGNOSTICO")),
            None,
        )
        if col_cie:
            top_cie = df[col_cie].astype(str).value_counts().head(10)
            resumen_analisis["columna_cie10_detectada"] = col_cie
            resumen_analisis["top_10_codigos"] = {str(k): int(v) for k, v in top_cie.items()}

            ruta_res_csv = STORE_DIR / f"resultado_{stem}_top_codigos.csv"
            top_cie.rename_axis(col_cie).reset_index(name="frecuencia").to_csv(
                ruta_res_csv, index=False, encoding="utf-8"
            )
    else:
        resumen_analisis["lineas_aprox"] = contenido_bytes.count(b"\n")

    # Guardar resultado JSON local y subir resultados al Chord mediante POST /upload
    ruta_res_json = STORE_DIR / f"resultado_{stem}.json"
    ruta_res_json.write_text(
        json.dumps(resumen_analisis, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    archivos_salida = [ruta_res_json]
    if ruta_res_csv is not None:
        archivos_salida.append(ruta_res_csv)

    print("\n[CHORD] Guardando resultados en el anillo Chord (POST /upload):")
    subidas_salida = cliente.subir_lote(archivos_salida, metodo=metodo_upload)
    resumen_analisis["chord_post_resultados"] = subidas_salida

    # Actualizamos la copia local con la metadata de subida
    ruta_res_json.write_text(
        json.dumps(resumen_analisis, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return resumen_analisis


def ejecutar_demostracion_completa(
    modo: str,
    carpeta_entrada: Path = FILES_DIR,
) -> List[Path]:
    """Corre los 3 servicios base y devuelve las rutas de los archivos de resultado generados."""
    _fijar_carpeta_entrada(carpeta_entrada)
    if not verificar_archivos_csv(carpeta_entrada):
        sys.exit(1)

    kax_mgr = KaxManager(modo=modo)
    try:
        r1 = mod_jerarquia.ejecutar_servicio_jerarquia(kax_mgr)
        r2 = mod_shm.ejecutar_servicio_memoria_compartida(kax_mgr)
        r3 = mod_buffering.ejecutar_servicio_buffering(kax_mgr)

        reporte_final = {
            "fecha_ejecucion": datetime.now().isoformat(timespec="seconds"),
            "modo_kax_utilizado": kax_mgr.modo_activo,
            "tema_5_2_jerarquia_memoria": r1,
            "tema_5_3_memoria_compartida": r2,
            "tema_5_4_buffering": r3,
        }

        ruta_consolidado = STORE_DIR / "reporte_integral_jerarquia_memoria.json"
        ruta_consolidado.write_text(
            json.dumps(reporte_final, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print("\n" + "=" * 72)
        print(" DEMOSTRACIÓN INTEGRAL COMPLETADA CON ÉXITO")
        print(f" Reporte consolidado guardado en: {ruta_consolidado}")
        print("=" * 72)

        posibles = [
            STORE_DIR / "resumen_egresos_x60_x84_shm.json",
            STORE_DIR / "reporte_buffering_x60_x84.json",
            ruta_consolidado,
        ]
        return [p for p in posibles if p.exists()]
    finally:
        print("\n[Limpieza] Liberando segmentos de memoria compartida local y en la nube...")
        kax_mgr.limpiar_todo()
        print("[Limpieza] Memoria liberada correctamente.")


def ejecutar_bateria_cache(
    modo: str,
    carpeta_entrada: Path = FILES_DIR,
) -> List[Path]:
    """Ejecuta la batería factorial FIFO/LRU (21 combinaciones) y devuelve sus archivos de salida."""
    _fijar_carpeta_entrada(carpeta_entrada)
    kax_mgr = KaxManager(modo=modo)
    try:
        mod_cache.ejecutar_bateria_experimentos_cache(kax_mgr)
        posibles = [
            STORE_DIR / "resultados_experimento_cache.json",
            STORE_DIR / "corridas_experimento_cache.csv",
        ]
        return [p for p in posibles if p.exists()]
    finally:
        kax_mgr.limpiar_todo()


def ejecutar_flujo_completo_chord(
    cliente: ChordClient,
    modo_kax: str,
    cache: Optional[str],
    metodo_upload: str,
    subir_inicial: bool = True,
    correr_servicios_base: bool = False,
    correr_experimento_cache: bool = True,
) -> None:
    """
    Flujo completo solicitado con Chord:
      1. POST /upload: sube los archivos de prueba iniciales al Chord (si `subir_inicial=True`).
      2. GET /upload/{name}[?cache=...]: recupera por nombre cada archivo desde el Chord.
      3. Ejecuta el procesamiento (batería de caché y/o los 3 servicios base) sobre los archivos recuperados.
      4. POST /upload: sube todos los archivos de resultados (JSON y CSV) y la traza de Chord al anillo.
    """
    traza: Dict[str, Any] = {
        "fecha_ejecucion": datetime.now().isoformat(timespec="seconds"),
        "chord_url": cliente.base_url,
        "cache_solicitada": cache or "default",
        "metodo_upload": metodo_upload,
        "subida_inicial_post": [],
        "recuperacion_get": [],
        "subida_resultados_post": [],
    }

    nombres_requeridos = TODOS_LOS_CSV if correr_servicios_base else ARCHIVOS_EGRESOS

    if subir_inicial:
        traza["subida_inicial_post"] = subir_archivos_prueba_a_chord(
            cliente, nombres=nombres_requeridos, metodo_upload=metodo_upload
        )

    print("\n" + "=" * 72)
    print(f" [CHORD] RECUPERANDO ARCHIVOS DE ENTRADA (GET /upload/{{name}}, cache={cache or 'default'})")
    print("=" * 72)
    traza["recuperacion_get"] = cliente.descargar_lote(
        nombres=nombres_requeridos,
        carpeta_destino=CHORD_DOWNLOAD_DIR,
        cache=cache,
    )

    archivos_resultados: List[Path] = []
    if correr_servicios_base:
        archivos_resultados.extend(
            ejecutar_demostracion_completa(modo=modo_kax, carpeta_entrada=CHORD_DOWNLOAD_DIR)
        )
    if correr_experimento_cache:
        archivos_resultados.extend(
            ejecutar_bateria_cache(modo=modo_kax, carpeta_entrada=CHORD_DOWNLOAD_DIR)
        )

    # Guardar traza de operaciones Chord
    ruta_traza = STORE_DIR / "traza_chord.json"
    ruta_traza.write_text(json.dumps(traza, ensure_ascii=False, indent=2), encoding="utf-8")
    archivos_resultados.append(ruta_traza)

    print("\n" + "=" * 72)
    print(f" [CHORD] GUARDANDO RESULTADOS EN CHORD (POST /upload — {metodo_upload})")
    print("=" * 72)
    traza["subida_resultados_post"] = cliente.subir_lote(archivos_resultados, metodo=metodo_upload)
    ruta_traza.write_text(json.dumps(traza, ensure_ascii=False, indent=2), encoding="utf-8")


# ==============================================================================
# MENÚ INTERACTIVO
# ==============================================================================
def menu_interactivo(
    modo_inicial: str,
    chord_url: str,
    cache_chord: Optional[str],
    metodo_upload: str,
) -> None:
    """Menú interactivo en consola con soporte para Kax local y anillo Chord."""
    modo_actual = modo_inicial
    url_actual = chord_url
    cache_actual = cache_chord
    metodo_actual = metodo_upload

    while True:
        print("\n" + "=" * 72)
        print(" APLICACIÓN INTEGRAL — JERARQUÍA DE MEMORIA Y ANILLO CHORD (X60–X84)")
        print(f" Modo Kax: {modo_actual.upper()} | Chord: {url_actual} | Caché Chord: {cache_actual or 'default'}")
        print("=" * 72)
        print("  [1] Servicio 1 — Jerarquía de Memoria (L1 -> SHM -> Disco -> Nube)")
        print("  [2] Servicio 2 — Memoria Compartida e IPC entre Procesos (Kax)")
        print("  [3] Servicio 3 — Buffering Productor-Consumidor y Overflow")
        print("  [4] Ejecutar los 3 servicios base completos (local)")
        print("  [5] Cambiar modo Kax (auto / kax / local)")
        print("  [6] [Chord] Subir archivos de prueba iniciales (POST /upload)")
        print("  [7] [Chord] Procesar archivo por nombre (GET -> Procesar -> POST resultados)")
        print("  [8] [Chord] Flujo completo: POST inicial -> GET -> Experimento Caché -> POST resultados")
        print("  [9] [Chord] Configurar URL del nodo, política de caché y método POST")
        print("  [0] Salir")

        opcion = input("\nElige una opción (0-9): ").strip()
        if opcion == "0":
            print("¡Hasta luego!")
            break
        elif opcion == "5":
            nuevo = input("Escribe el modo Kax ('kax', 'local' o 'auto'): ").strip().lower()
            if nuevo in ("kax", "local", "auto"):
                modo_actual = nuevo
                print(f"Modo Kax cambiado a: {modo_actual.upper()}")
            else:
                print("Opción no válida.")
        elif opcion == "9":
            nueva_url = input(f"URL del nodo Chord [{url_actual}]: ").strip()
            if nueva_url:
                url_actual = nueva_url
            nueva_cache = input(
                f"Política de caché ('lru', 'fifo', 'none' o Enter para default) [{cache_actual or 'default'}]: "
            ).strip().lower()
            cache_actual = nueva_cache if nueva_cache in ("lru", "fifo", "none") else None
            nuevo_metodo = input(
                f"Método POST ('multipart' o 'binary') [{metodo_actual}]: "
            ).strip().lower()
            if nuevo_metodo in ("multipart", "binary"):
                metodo_actual = nuevo_metodo
        elif opcion in ("1", "2", "3", "4"):
            _fijar_carpeta_entrada(FILES_DIR)
            if not verificar_archivos_csv(FILES_DIR):
                continue
            if opcion == "4":
                ejecutar_demostracion_completa(modo_actual, FILES_DIR)
            else:
                kax_mgr = KaxManager(modo=modo_actual)
                try:
                    if opcion == "1":
                        mod_jerarquia.ejecutar_servicio_jerarquia(kax_mgr)
                    elif opcion == "2":
                        mod_shm.ejecutar_servicio_memoria_compartida(kax_mgr)
                    elif opcion == "3":
                        mod_buffering.ejecutar_servicio_buffering(kax_mgr)
                finally:
                    kax_mgr.limpiar_todo()
        elif opcion == "6":
            cliente = ChordClient(base_url=url_actual)
            subir_archivos_prueba_a_chord(cliente, metodo_upload=metodo_actual)
        elif opcion == "7":
            nombre = input("Nombre exacto del archivo en Chord (ej. Egresos2023_X60_X84.csv): ").strip()
            if not nombre:
                print("Debes indicar un nombre de archivo.")
                continue
            cliente = ChordClient(base_url=url_actual)
            procesar_archivo_desde_chord(
                cliente,
                nombre_archivo=nombre,
                cache=cache_actual,
                metodo_upload=metodo_actual,
            )
        elif opcion == "8":
            cliente = ChordClient(base_url=url_actual)
            ejecutar_flujo_completo_chord(
                cliente=cliente,
                modo_kax=modo_actual,
                cache=cache_actual,
                metodo_upload=metodo_actual,
                subir_inicial=True,
                correr_servicios_base=False,
                correr_experimento_cache=True,
            )
        else:
            print("Opción no reconocida. Elige un número del 0 al 9.")


def main() -> None:
    asegurar_carpetas()
    parser = argparse.ArgumentParser(
        description="Aplicación de Jerarquía de Memoria, Caché FIFO/LRU y Cliente Chord (X60–X84)."
    )
    parser.add_argument(
        "--todo",
        action="store_true",
        help="Ejecuta los 3 servicios base completos.",
    )
    parser.add_argument(
        "--experimento-cache",
        action="store_true",
        help="Ejecuta la batería factorial de experimentos de caché FIFO/LRU.",
    )
    parser.add_argument(
        "--modo",
        choices=["auto", "kax", "local"],
        default="auto",
        help="Modo de Kax: auto, kax o local.",
    )
    parser.add_argument(
        "--chord-url",
        default=CHORD_BASE_URL,
        help=f"URL base del nodo Chord (por defecto: {CHORD_BASE_URL}).",
    )
    parser.add_argument(
        "--cache-chord",
        choices=["default", "lru", "fifo", "none"],
        default=CHORD_CACHE_POLICY or "default",
        help="Parámetro ?cache= enviado en GET /upload/{name}.",
    )
    parser.add_argument(
        "--metodo-upload",
        choices=["multipart", "binary"],
        default=CHORD_UPLOAD_METHOD,
        help="Opción de POST /upload: multipart (Opción A) o binary (Opción B con ?name=).",
    )
    parser.add_argument(
        "--subir-inicial",
        action="store_true",
        help="Sube los archivos de prueba de files/ al Chord usando POST /upload.",
    )
    parser.add_argument(
        "--archivo",
        action="append",
        help="Nombre del archivo en Chord a recuperar con GET, procesar y subir resultado con POST (puede repetirse).",
    )
    parser.add_argument(
        "--flujo-chord",
        action="store_true",
        help="Ejecuta el flujo completo con Chord: POST inicial -> GET -> Procesamiento -> POST resultados.",
    )
    parser.add_argument(
        "--sin-subir-inicial",
        action="store_true",
        help="Usado junto con --flujo-chord si los CSV ya fueron subidos previamente al Chord.",
    )
    args = parser.parse_args()

    cache_val = None if args.cache_chord == "default" else args.cache_chord
    cliente = ChordClient(base_url=args.chord_url)

    # 1. Flujo completo integrado con Chord
    if args.flujo_chord:
        correr_base = args.todo
        correr_cache = args.experimento_cache or (not args.todo)
        ejecutar_flujo_completo_chord(
            cliente=cliente,
            modo_kax=args.modo,
            cache=cache_val,
            metodo_upload=args.metodo_upload,
            subir_inicial=not args.sin_subir_inicial,
            correr_servicios_base=correr_base,
            correr_experimento_cache=correr_cache,
        )
        return

    # 2. Subida inicial y/o procesamiento individual de archivos por nombre desde Chord
    ejecuto_accion_chord = False
    if args.subir_inicial:
        subir_archivos_prueba_a_chord(cliente, metodo_upload=args.metodo_upload)
        ejecuto_accion_chord = True

    if args.archivo:
        for entrada in args.archivo:
            for nombre in [n.strip() for n in entrada.split(",") if n.strip()]:
                procesar_archivo_desde_chord(
                    cliente=cliente,
                    nombre_archivo=nombre,
                    cache=cache_val,
                    metodo_upload=args.metodo_upload,
                )
        ejecuto_accion_chord = True

    if ejecuto_accion_chord:
        return

    # 3. Modos locales / Kax directos sin Chord
    if args.todo:
        ejecutar_demostracion_completa(args.modo, FILES_DIR)
    elif args.experimento_cache:
        ejecutar_bateria_cache(args.modo, FILES_DIR)
    else:
        menu_interactivo(args.modo, args.chord_url, cache_val, args.metodo_upload)


if __name__ == "__main__":
    main()
