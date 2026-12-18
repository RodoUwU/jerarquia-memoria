"""
subir_y_medir_chord.py
======================
Sube los 4 archivos CSV de prueba (X60–X84) uno por uno al anillo Chord mediante
POST /upload, mide el tiempo exacto de carga de cada archivo y genera los archivos
de resultados en `store/`:
  - store/tiempos_carga_chord.csv
  - store/tiempos_carga_chord.json

Maneja errores por archivo (como HTTP 503 DeadlineExceeded en archivos muy grandes)
sin interrumpir la generación del reporte, e incluye soporte opcional (`--dividir-mb`)
para partir archivos grandes en bloques más pequeños si el servidor gRPC del Chord
tiene un timeout corto.

Uso:
  python3 subir_y_medir_chord.py
  python3 subir_y_medir_chord.py --metodo binary
  python3 subir_y_medir_chord.py --dividir-mb 5
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from chord_client import ChordClient
from config import FILES_DIR, STORE_DIR, TODOS_LOS_CSV, asegurar_carpetas

DEFAULT_CHORD_URL = "http://148.247.204.71:8000"


def _dividir_csv_en_partes(ruta: Path, max_mb: float, carpeta_tmp: Path) -> List[Path]:
    """Divide un CSV grande en partes de ~`max_mb` MB conservando la cabecera en cada parte."""
    carpeta_tmp.mkdir(parents=True, exist_ok=True)
    max_bytes = int(max_mb * 1024 * 1024)
    partes: List[Path] = []

    with ruta.open("rb") as f:
        cabecera = f.readline()
        num_parte = 1
        actual = bytearray(cabecera)

        for linea in f:
            if len(actual) + len(linea) > max_bytes and len(actual) > len(cabecera):
                ruta_parte = carpeta_tmp / f"{ruta.stem}_parte{num_parte:02d}{ruta.suffix}"
                ruta_parte.write_bytes(actual)
                partes.append(ruta_parte)
                num_parte += 1
                actual = bytearray(cabecera)
            actual.extend(linea)

        if len(actual) > len(cabecera) or not partes:
            ruta_parte = carpeta_tmp / f"{ruta.stem}_parte{num_parte:02d}{ruta.suffix}"
            ruta_parte.write_bytes(actual)
            partes.append(ruta_parte)

    return partes


def _intentar_subida(
    cliente: ChordClient,
    ruta: Path,
    orden: int,
    total: int,
    metodo: str,
) -> Dict[str, Any]:
    """Intenta subir un archivo y devuelve el registro con métricas o el error capturado."""
    tamano_bytes = ruta.stat().st_size
    tamano_mb = tamano_bytes / (1024.0 * 1024.0)
    print(f"\n[{orden}/{total}] Subiendo {ruta.name} ({tamano_mb:.4f} MB)...")

    t0 = time.perf_counter()
    try:
        info = cliente.subir_archivo(ruta, metodo=metodo)
        tiempo_ms = float(info["latencia_ms"])
        tiempo_s = tiempo_ms / 1000.0
        velocidad_mb_s = (tamano_mb / tiempo_s) if tiempo_s > 0 else 0.0

        fila: Dict[str, Any] = {
            "orden": orden,
            "archivo": info["name"],
            "tamano_bytes": int(info["size"]),
            "tamano_mb": round(tamano_mb, 4),
            "tiempo_carga_ms": round(tiempo_ms, 3),
            "tiempo_carga_s": round(tiempo_s, 4),
            "velocidad_mb_s": round(velocidad_mb_s, 3),
            "estado": "OK",
            "status_code": info["status_code"],
            "owner": info["owner"],
            "hops": info["hops"],
            "metodo_upload": metodo,
            "error": "",
            "fecha_hora": datetime.now().isoformat(timespec="seconds"),
        }
        print(
            f"   OK (HTTP {fila['status_code']}) | Tiempo: {fila['tiempo_carga_ms']:.3f} ms "
            f"({fila['tiempo_carga_s']:.4f} s) | Velocidad: {fila['velocidad_mb_s']:.3f} MB/s | "
            f"Owner: {fila['owner']} | Hops: {fila['hops']}"
        )
        return fila
    except Exception as exc:
        tiempo_ms = (time.perf_counter() - t0) * 1000.0
        tiempo_s = tiempo_ms / 1000.0
        fila = {
            "orden": orden,
            "archivo": ruta.name,
            "tamano_bytes": tamano_bytes,
            "tamano_mb": round(tamano_mb, 4),
            "tiempo_carga_ms": round(tiempo_ms, 3),
            "tiempo_carga_s": round(tiempo_s, 4),
            "velocidad_mb_s": 0.0,
            "estado": "ERROR",
            "status_code": 503 if "503" in str(exc) else 0,
            "owner": "",
            "hops": "",
            "metodo_upload": metodo,
            "error": str(exc),
            "fecha_hora": datetime.now().isoformat(timespec="seconds"),
        }
        print(f"   ERROR tras {tiempo_s:.2f} s -> {exc}")
        return fila


def subir_uno_por_uno_y_medir(
    chord_url: str,
    metodo: str = "multipart",
    subir_reporte_a_chord: bool = True,
    dividir_mb: Optional[float] = None,
) -> Dict[str, Any]:
    """Sube los 4 CSV uno por uno, mide tiempos y siempre guarda CSV + JSON en store/."""
    asegurar_carpetas()
    cliente = ChordClient(base_url=chord_url)

    rutas_a_subir: List[Path] = []
    carpeta_partes = STORE_DIR / "partes_chord"

    for nombre in TODOS_LOS_CSV:
        ruta = FILES_DIR / nombre
        if not ruta.exists():
            raise FileNotFoundError(
                f"No se encontró '{nombre}' en {FILES_DIR}. Verifica que los 4 CSV estén en files/."
            )
        tam_mb = ruta.stat().st_size / (1024.0 * 1024.0)
        if dividir_mb and tam_mb > dividir_mb:
            print(f"[INFO] '{nombre}' pesa {tam_mb:.2f} MB (> {dividir_mb} MB); dividiendo en partes...")
            rutas_a_subir.extend(_dividir_csv_en_partes(ruta, dividir_mb, carpeta_partes))
        else:
            rutas_a_subir.append(ruta)

    print("\n" + "=" * 86)
    print(f" SUBIDA UNO POR UNO AL ANILLO CHORD ({chord_url}) — MÉTODO: {metodo}")
    print("=" * 86)

    registros: List[Dict[str, Any]] = []
    for idx, ruta in enumerate(rutas_a_subir, start=1):
        registros.append(_intentar_subida(cliente, ruta, idx, len(rutas_a_subir), metodo))

    exitosos = [r for r in registros if r["estado"] == "OK"]
    tiempos_ok = [r["tiempo_carga_ms"] for r in exitosos]
    total_bytes_ok = sum(r["tamano_bytes"] for r in exitosos)
    total_ms_ok = sum(tiempos_ok)

    resumen: Dict[str, Any] = {
        "fecha_ejecucion": datetime.now().isoformat(timespec="seconds"),
        "chord_url": chord_url,
        "metodo_upload": metodo,
        "archivos_intentados": len(registros),
        "archivos_exitosos": len(exitosos),
        "archivos_con_error": len(registros) - len(exitosos),
        "tamano_exitoso_bytes": total_bytes_ok,
        "tamano_exitoso_mb": round(total_bytes_ok / (1024.0 * 1024.0), 4),
        "tiempo_total_exitoso_ms": round(total_ms_ok, 3),
        "tiempo_total_exitoso_s": round(total_ms_ok / 1000.0, 4),
        "tiempo_promedio_exitoso_ms": round(statistics.mean(tiempos_ok), 3) if tiempos_ok else 0.0,
        "tiempo_mediana_exitoso_ms": round(statistics.median(tiempos_ok), 3) if tiempos_ok else 0.0,
        "detalle_por_archivo": registros,
    }

    # 1. Guardar siempre el CSV y el JSON aunque algún archivo haya dado error
    ruta_csv = STORE_DIR / "tiempos_carga_chord.csv"
    with ruta_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(registros[0].keys()))
        writer.writeheader()
        writer.writerows(registros)

    ruta_json = STORE_DIR / "tiempos_carga_chord.json"
    ruta_json.write_text(
        json.dumps(resumen, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print("\n" + "-" * 86)
    print(f"{'Archivo':<36} {'Estado':<7} {'Tamaño(MB)':>11} {'Tiempo(ms)':>12} {'Hops':>6}")
    print("-" * 86)
    for r in registros:
        print(
            f"{r['archivo']:<36} {r['estado']:<7} {r['tamano_mb']:>11.4f} "
            f"{r['tiempo_carga_ms']:>12.3f} {str(r['hops']):>6}"
        )
    print("-" * 86)
    print(
        f"Exitosos: {len(exitosos)}/{len(registros)} | "
        f"Total OK: {resumen['tamano_exitoso_mb']:.4f} MB en {resumen['tiempo_total_exitoso_s']:.4f} s"
    )
    print(f"\nArchivos generados:\n  - {ruta_csv}\n  - {ruta_json}")

    # 2. Subir también los archivos de tiempos al Chord (POST /upload)
    if subir_reporte_a_chord:
        print("\n[CHORD] Guardando archivos de tiempos en el anillo Chord (POST /upload):")
        try:
            cliente.subir_lote([ruta_csv, ruta_json], metodo=metodo)
        except Exception as exc:
            print(f"   [AVISO] No se pudieron subir los reportes de tiempos al Chord: {exc}")

    return resumen


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sube los 4 CSV de prueba uno por uno a Chord y guarda sus tiempos de carga."
    )
    parser.add_argument(
        "--chord-url",
        default=DEFAULT_CHORD_URL,
        help=f"URL base del nodo Chord sin /upload al final (por defecto: {DEFAULT_CHORD_URL}).",
    )
    parser.add_argument(
        "--metodo",
        choices=["multipart", "binary"],
        default="multipart",
        help="Método POST /upload: multipart (Opción A) o binary (Opción B con ?name=).",
    )
    parser.add_argument(
        "--dividir-mb",
        type=float,
        default=None,
        help="Divide automáticamente cualquier CSV mayor a este tamaño (en MB) en partes antes de subir.",
    )
    parser.add_argument(
        "--no-subir-reporte",
        action="store_true",
        help="Guarda los archivos de tiempos solo en store/ sin subirlos a Chord.",
    )
    args = parser.parse_args()

    subir_uno_por_uno_y_medir(
        chord_url=args.chord_url,
        metodo=args.metodo,
        subir_reporte_a_chord=not args.no_subir_reporte,
        dividir_mb=args.dividir_mb,
    )


if __name__ == "__main__":
    main()