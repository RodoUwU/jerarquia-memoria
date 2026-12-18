"""
informe_sqlalchemy_chord.py
===========================
Trabaja con los 4 archivos ya subidos al anillo Chord:
  - Egresos2023_X60_X84.csv
  - Egresos2024_X60_X84.csv
  - Egresos2025_X60_X84.csv
  - mortality_suicidios_X60_X84.csv

Flujo completo:
  1. Recupera los 4 archivos desde Chord mediante GET /upload/{name}[?cache=...].
  2. Carga los 3 archivos de egresos y el archivo masivo de mortalidad (por bloques
     de 50,000 filas) en SQLite usando SQLAlchemy ORM con índices en (anio, causa_cie3).
  3. Genera los informes con consultas ORM por año y causa (rango CIE-10 X60–X80):
       - store/informe_anio_causa_x60_x80.csv
       - store/informe_mortalidad_por_anio.csv
       - store/informe_anio_causa_x60_x80.json
     y permite búsquedas puntuales por --anio y/o --causa.
  4. Opcionalmente (--con-experimentos y/o --con-servicios) vuelve a correr la
     batería FIFO/LRU y/o los 3 servicios base sobre los 4 CSV recuperados de Chord.
  5. Sube todos los resultados generados de vuelta al Chord con POST /upload.

Requisitos extra (una sola vez dentro de .venv):
  pip install sqlalchemy

Ejemplos de uso:
  # Informe completo (4 archivos desde Chord) + subir resultados a Chord:
  python3 informe_sqlalchemy_chord.py --cache lru

  # Informe + volver a correr experimentos FIFO/LRU sobre los archivos de Chord:
  python3 informe_sqlalchemy_chord.py --cache lru --con-experimentos --modo local

  # Informe + experimentos FIFO/LRU + los 3 servicios base (incl. Buffering con el 4.º CSV):
  python3 informe_sqlalchemy_chord.py --cache lru --con-experimentos --con-servicios --modo local

  # Búsqueda específica con SQLAlchemy (por año y/o causa):
  python3 informe_sqlalchemy_chord.py --anio 2024 --causa X70 --no-subir-resultados
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
from sqlalchemy import Column, Float, Index, Integer, String, case, create_engine, func, select
from sqlalchemy.orm import Session, declarative_base

import config
import servicios.buffering_pipeline as mod_buffering
import servicios.experimento_cache as mod_cache
import servicios.jerarquia_memoria as mod_jerarquia
import servicios.memoria_compartida as mod_shm
from chord_client import ChordClient
from config import (
    ARCHIVO_MORTALIDAD,
    ARCHIVOS_EGRESOS,
    CHORD_DOWNLOAD_DIR,
    STORE_DIR,
    TODOS_LOS_CSV,
    asegurar_carpetas,
)
from kax_adapter import KaxManager

DEFAULT_CHORD_URL = "http://148.247.204.71:8000"
Base = declarative_base()


# ==============================================================================
# 1. MODELOS RELACIONALES SQLALCHEMY ORM (EGRESOS + MORTALIDAD)
# ==============================================================================
class EgresoHospitalario(Base):
    """Tabla de egresos hospitalarios 2023–2025 indexada por año y causa CIE-10."""

    __tablename__ = "egresos_hospitalarios"

    id = Column(Integer, primary_key=True, autoincrement=True)
    anio = Column(Integer, nullable=False, index=True)
    causa_cie3 = Column(String(10), nullable=False, index=True)
    causa_completa = Column(String(20), nullable=False)
    edad = Column(Integer, nullable=False)
    dias_estancia = Column(Integer, nullable=False)
    sexo = Column(Integer, nullable=False)
    archivo_origen = Column(String(80), nullable=False)

    __table_args__ = (
        Index("idx_egresos_anio_causa", "anio", "causa_cie3"),
    )


class MortalidadSuicidio(Base):
    """Tabla de mortalidad (4.º archivo) cargada por bloques e indexada por año y causa."""

    __tablename__ = "mortalidad_suicidios"

    id = Column(Integer, primary_key=True, autoincrement=True)
    anio = Column(Integer, nullable=False, index=True)
    causa_cie3 = Column(String(20), nullable=False, index=True)
    observacion = Column(Float, nullable=True)

    __table_args__ = (
        Index("idx_mort_anio_causa", "anio", "causa_cie3"),
    )


def _generar_rango_cie10(desde: str, hasta: str) -> List[str]:
    """Construye la lista ordenada de códigos CIE-10 de 3 caracteres, ej. X60..X80."""
    pref_ini, num_ini = desde[0].upper(), int(desde[1:])
    pref_fin, num_fin = hasta[0].upper(), int(hasta[1:])
    if pref_ini != pref_fin or num_ini > num_fin:
        raise ValueError(f"Rango CIE-10 inválido: {desde} a {hasta} (ejemplo válido: X60 a X80).")
    return [f"{pref_ini}{n:02d}" for n in range(num_ini, num_fin + 1)]


# ==============================================================================
# 2. CARGA DE LOS 4 CSV DESCARGADOS DE CHORD A SQLALCHEMY
# ==============================================================================
def cargar_datos_en_sqlalchemy(
    rutas_egresos: List[Path],
    ruta_mortalidad: Optional[Path],
    ruta_db: Path,
) -> Dict[str, Any]:
    """Crea la base SQLite con SQLAlchemy e inserta egresos y mortalidad (por chunks)."""
    if ruta_db.exists():
        ruta_db.unlink()

    engine = create_engine(f"sqlite:///{ruta_db}", future=True)
    Base.metadata.create_all(engine)

    t0 = time.perf_counter()
    total_egresos = 0
    total_mortalidad = 0

    with Session(engine) as session:
        # 1) Carga de los 3 archivos de egresos hospitalarios
        for ruta in rutas_egresos:
            anio = int(ruta.stem.replace("Egresos", "").split("_")[0])
            df = pd.read_csv(ruta, low_memory=False)

            col_causa = "CAUSAEXT" if "CAUSAEXT" in df.columns else (
                "AFECPRIN" if "AFECPRIN" in df.columns else df.columns[0]
            )
            causas_full = df[col_causa].astype(str).str.strip().str.upper()
            causas_cie3 = causas_full.str[:3]
            edades = pd.to_numeric(df.get("EDAD", 999), errors="coerce").fillna(999).astype(int)
            estancias = pd.to_numeric(df.get("DIAS_ESTA", 0), errors="coerce").fillna(0).astype(int)
            sexos = pd.to_numeric(df.get("SEXO", 0), errors="coerce").fillna(0).astype(int)

            lote = [
                {
                    "anio": anio,
                    "causa_cie3": c3,
                    "causa_completa": cf,
                    "edad": int(ed),
                    "dias_estancia": int(es),
                    "sexo": int(sx),
                    "archivo_origen": ruta.name,
                }
                for c3, cf, ed, es, sx in zip(causas_cie3, causas_full, edades, estancias, sexos)
            ]
            session.bulk_insert_mappings(EgresoHospitalario, lote)
            total_egresos += len(lote)
        session.commit()

        # 2) Carga por bloques del 4.º archivo (mortality_suicidios_X60_X84.csv)
        if ruta_mortalidad is not None and ruta_mortalidad.exists():
            lector = pd.read_csv(ruta_mortalidad, chunksize=50_000, low_memory=False)
            for chunk in lector:
                col_anio = next(
                    (c for c in chunk.columns if c.lower() in ("temporal", "anio", "year", "año")),
                    None,
                )
                col_obs = next(
                    (c for c in chunk.columns if c.lower() in ("observation", "observacion", "valor", "value")),
                    None,
                )
                col_causa_m = next(
                    (
                        c
                        for c in chunk.columns
                        if any(k in c.lower() for k in ("causa", "cause", "cie", "icd"))
                    ),
                    None,
                )

                anios = (
                    pd.to_numeric(chunk[col_anio], errors="coerce").fillna(0).astype(int)
                    if col_anio
                    else pd.Series([0] * len(chunk))
                )
                obs = (
                    pd.to_numeric(chunk[col_obs], errors="coerce")
                    if col_obs
                    else pd.Series([None] * len(chunk))
                )
                causas = (
                    chunk[col_causa_m].astype(str).str.strip().str.upper().str[:3]
                    if col_causa_m
                    else pd.Series(["X60-X84"] * len(chunk))
                )

                lote_m = [
                    {
                        "anio": int(a),
                        "causa_cie3": str(c),
                        "observacion": None if pd.isna(o) else float(o),
                    }
                    for a, c, o in zip(anios, causas, obs)
                ]
                session.bulk_insert_mappings(MortalidadSuicidio, lote_m)
                total_mortalidad += len(lote_m)
            session.commit()

    tiempo_carga_ms = (time.perf_counter() - t0) * 1000.0
    return {
        "engine": engine,
        "ruta_db": str(ruta_db),
        "total_egresos_cargados": total_egresos,
        "total_mortalidad_cargados": total_mortalidad,
        "tiempo_carga_db_ms": round(tiempo_carga_ms, 3),
    }


# ==============================================================================
# 3. CONSULTAS SQLALCHEMY E INFORMES (EGRESOS X60–X80 + MORTALIDAD)
# ==============================================================================
def generar_informe_egresos(
    engine: Any,
    desde: str = "X60",
    hasta: str = "X80",
    filtro_anio: Optional[int] = None,
    filtro_causa: Optional[str] = None,
) -> Dict[str, Any]:
    """Ejecuta agregaciones ORM por año y causa en el rango indicado (X60–X80)."""
    codigos_rango = _generar_rango_cie10(desde, hasta)
    t0 = time.perf_counter()

    with Session(engine) as session:
        condiciones = [EgresoHospitalario.causa_cie3.in_(codigos_rango)]
        if filtro_anio is not None:
            condiciones.append(EgresoHospitalario.anio == filtro_anio)
        if filtro_causa is not None:
            condiciones.append(EgresoHospitalario.causa_cie3 == filtro_causa.strip().upper()[:3])

        edad_valida = case(
            (EgresoHospitalario.edad != 999, EgresoHospitalario.edad),
            else_=None,
        )
        es_hombre = case((EgresoHospitalario.sexo == 1, 1), else_=0)
        es_mujer = case((EgresoHospitalario.sexo == 2, 1), else_=0)

        stmt = (
            select(
                EgresoHospitalario.anio,
                EgresoHospitalario.causa_cie3,
                func.count(EgresoHospitalario.id).label("egresos"),
                func.sum(es_hombre).label("hombres"),
                func.sum(es_mujer).label("mujeres"),
                func.avg(edad_valida).label("edad_promedio"),
                func.avg(EgresoHospitalario.dias_estancia).label("estancia_promedio"),
            )
            .where(*condiciones)
            .group_by(EgresoHospitalario.anio, EgresoHospitalario.causa_cie3)
            .order_by(EgresoHospitalario.anio, EgresoHospitalario.causa_cie3)
        )
        filas_db = session.execute(stmt).all()

        stmt_anios = (
            select(
                EgresoHospitalario.anio,
                func.count(EgresoHospitalario.id).label("total_egresos"),
            )
            .where(*condiciones)
            .group_by(EgresoHospitalario.anio)
            .order_by(EgresoHospitalario.anio)
        )
        totales_por_anio = {int(r.anio): int(r.total_egresos) for r in session.execute(stmt_anios).all()}

        stmt_causas = (
            select(
                EgresoHospitalario.causa_cie3,
                func.count(EgresoHospitalario.id).label("total_egresos"),
            )
            .where(*condiciones)
            .group_by(EgresoHospitalario.causa_cie3)
            .order_by(func.count(EgresoHospitalario.id).desc())
        )
        totales_por_causa = [
            {"causa_cie3": r.causa_cie3, "total_egresos": int(r.total_egresos)}
            for r in session.execute(stmt_causas).all()
        ]

    tiempo_consulta_ms = (time.perf_counter() - t0) * 1000.0

    detalle: List[Dict[str, Any]] = []
    for r in filas_db:
        tot_anio = totales_por_anio.get(int(r.anio), 1)
        pct_anio = (int(r.egresos) / tot_anio * 100.0) if tot_anio > 0 else 0.0
        detalle.append({
            "anio": int(r.anio),
            "causa_cie3": r.causa_cie3,
            "egresos": int(r.egresos),
            "hombres": int(r.hombres or 0),
            "mujeres": int(r.mujeres or 0),
            "edad_promedio": round(float(r.edad_promedio), 2) if r.edad_promedio is not None else 0.0,
            "estancia_promedio_dias": round(float(r.estancia_promedio), 2) if r.estancia_promedio is not None else 0.0,
            "porcentaje_en_anio": round(pct_anio, 2),
        })

    return {
        "rango_causas": f"{desde.upper()}-{hasta.upper()}",
        "filtro_anio": filtro_anio,
        "filtro_causa": filtro_causa.upper() if filtro_causa else None,
        "tiempo_consulta_sqlalchemy_ms": round(tiempo_consulta_ms, 3),
        "total_egresos_filtrados": sum(totales_por_anio.values()),
        "totales_por_anio": totales_por_anio,
        "top_causas": totales_por_causa[:10],
        "totales_por_causa": totales_por_causa,
        "detalle_anio_causa": detalle,
    }


def generar_informe_mortalidad(
    engine: Any,
    desde: str = "X60",
    hasta: str = "X80",
    filtro_anio: Optional[int] = None,
    filtro_causa: Optional[str] = None,
) -> Dict[str, Any]:
    """Ejecuta agregaciones ORM sobre la tabla de mortalidad (4.º archivo)."""
    codigos_rango = _generar_rango_cie10(desde, hasta)
    t0 = time.perf_counter()

    with Session(engine) as session:
        condiciones = []
        if filtro_anio is not None:
            condiciones.append(MortalidadSuicidio.anio == filtro_anio)

        # Si el CSV de mortalidad trae códigos individuales X60..X84, filtramos por rango;
        # si viene agregado como "X60-X84", conservamos esos registros.
        if filtro_causa is not None:
            c_norm = filtro_causa.strip().upper()[:3]
            condiciones.append(MortalidadSuicidio.causa_cie3.in_([c_norm, "X60-X84"]))
        else:
            condiciones.append(MortalidadSuicidio.causa_cie3.in_(codigos_rango + ["X60-X84"]))

        stmt = (
            select(
                MortalidadSuicidio.anio,
                MortalidadSuicidio.causa_cie3,
                func.count(MortalidadSuicidio.id).label("registros"),
                func.count(MortalidadSuicidio.observacion).label("observaciones_validas"),
                func.sum(MortalidadSuicidio.observacion).label("suma_observacion"),
                func.avg(MortalidadSuicidio.observacion).label("promedio_observacion"),
            )
            .where(*condiciones)
            .group_by(MortalidadSuicidio.anio, MortalidadSuicidio.causa_cie3)
            .order_by(MortalidadSuicidio.anio, MortalidadSuicidio.causa_cie3)
        )
        filas = session.execute(stmt).all()

    tiempo_ms = (time.perf_counter() - t0) * 1000.0
    detalle = [
        {
            "anio": int(r.anio),
            "causa_cie3": r.causa_cie3,
            "registros": int(r.registros),
            "observaciones_validas": int(r.observaciones_validas),
            "suma_observacion": round(float(r.suma_observacion), 4) if r.suma_observacion is not None else 0.0,
            "promedio_observacion": round(float(r.promedio_observacion), 4) if r.promedio_observacion is not None else 0.0,
        }
        for r in filas
    ]

    return {
        "tiempo_consulta_mortalidad_ms": round(tiempo_ms, 3),
        "total_filas_agrupadas": len(detalle),
        "total_registros_mortalidad": sum(d["registros"] for d in detalle),
        "detalle_mortalidad": detalle,
    }


# ==============================================================================
# 4. FLUJO COMPLETO: CHORD GET (4 CSV) -> SQLALCHEMY -> EXPERIMENTOS -> CHORD POST
# ==============================================================================
def main() -> None:
    asegurar_carpetas()
    parser = argparse.ArgumentParser(
        description="Genera informe año y causa (X60–X80) con SQLAlchemy usando los 4 CSV en Chord."
    )
    parser.add_argument("--chord-url", default=DEFAULT_CHORD_URL, help=f"URL base del nodo Chord ({DEFAULT_CHORD_URL}).")
    parser.add_argument("--cache", choices=["default", "lru", "fifo", "none"], default="default", help="Política ?cache= para GET.")
    parser.add_argument("--metodo", choices=["multipart", "binary"], default="multipart", help="Método POST /upload.")
    parser.add_argument("--desde", default="X60", help="Código CIE-10 inicial (por defecto: X60).")
    parser.add_argument("--hasta", default="X80", help="Código CIE-10 final (por defecto: X80).")
    parser.add_argument("--anio", type=int, default=None, help="Filtrar por un año específico (ej. 2024).")
    parser.add_argument("--causa", default=None, help="Filtrar por una causa específica (ej. X70).")
    parser.add_argument(
        "--con-experimentos",
        action="store_true",
        help="Vuelve a correr la batería de experimentos FIFO/LRU sobre los archivos recuperados de Chord.",
    )
    parser.add_argument(
        "--con-servicios",
        action="store_true",
        help="Vuelve a correr los 3 servicios base (Jerarquía, SHM/IPC y Buffering) sobre los 4 CSV de Chord.",
    )
    parser.add_argument("--modo", choices=["auto", "kax", "local"], default="local", help="Modo Kax para servicios/experimentos.")
    parser.add_argument("--no-subir-resultados", action="store_true", help="No sube los resultados de vuelta al Chord.")
    args = parser.parse_args()

    cache_param = None if args.cache == "default" else args.cache
    cliente = ChordClient(base_url=args.chord_url)

    # PASO 1: Recuperar los 4 archivos desde Chord (GET /upload/{name})
    print("\n" + "=" * 84)
    print(f" [1/4] RECUPERANDO LOS 4 CSV DESDE CHORD (GET /upload/{{name}}, cache={args.cache})")
    print("=" * 84)
    descargas: List[Dict[str, Any]] = []
    for nombre in TODOS_LOS_CSV:
        destino = CHORD_DOWNLOAD_DIR / nombre
        try:
            info = cliente.descargar_archivo(nombre=nombre, cache=cache_param, ruta_destino=destino)
            print(
                f"  [GET  {info['status_code']}] {info['name']} ({info['size']:,} bytes) -> "
                f"owner={info['owner']}, hops={info['hops']}, cache_hit={info['cache_hit']}, "
                f"tiempo={info['latencia_ms']} ms"
            )
            descargas.append({k: v for k, v in info.items() if k != "contenido"})
        except Exception as exc:
            print(f"  [AVISO] No se pudo descargar '{nombre}' desde Chord: {exc}")
            descargas.append({"operacion": "GET", "name": nombre, "error": str(exc)})

    rutas_egresos = [CHORD_DOWNLOAD_DIR / n for n in ARCHIVOS_EGRESOS if (CHORD_DOWNLOAD_DIR / n).exists()]
    ruta_mortalidad = CHORD_DOWNLOAD_DIR / ARCHIVO_MORTALIDAD
    if not ruta_mortalidad.exists():
        ruta_mortalidad = None

    # PASO 2: Cargar en SQLite con SQLAlchemy ORM y generar informes
    print("\n" + "=" * 84)
    print(f" [2/4] CARGANDO EN SQLALCHEMY Y GENERANDO INFORME ({args.desde.upper()}–{args.hasta.upper()})")
    print("=" * 84)
    ruta_db = STORE_DIR / "salud_x60_x84.db"
    carga_info = cargar_datos_en_sqlalchemy(rutas_egresos, ruta_mortalidad, ruta_db)

    informe_egresos = generar_informe_egresos(
        engine=carga_info["engine"],
        desde=args.desde,
        hasta=args.hasta,
        filtro_anio=args.anio,
        filtro_causa=args.causa,
    )
    informe_mort = generar_informe_mortalidad(
        engine=carga_info["engine"],
        desde=args.desde,
        hasta=args.hasta,
        filtro_anio=args.anio,
        filtro_causa=args.causa,
    )

    sufijo = f"{args.desde.lower()}_{args.hasta.lower()}"
    if args.anio:
        sufijo += f"_{args.anio}"
    if args.causa:
        sufijo += f"_{args.causa.lower()}"

    ruta_csv_egresos = STORE_DIR / f"informe_anio_causa_{sufijo}.csv"
    ruta_csv_mort = STORE_DIR / f"informe_mortalidad_{sufijo}.csv"
    ruta_json = STORE_DIR / f"informe_anio_causa_{sufijo}.json"

    detalle_eg = informe_egresos["detalle_anio_causa"]
    if detalle_eg:
        with ruta_csv_egresos.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(detalle_eg[0].keys()))
            writer.writeheader()
            writer.writerows(detalle_eg)

    detalle_mo = informe_mort["detalle_mortalidad"]
    if detalle_mo:
        with ruta_csv_mort.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(detalle_mo[0].keys()))
            writer.writeheader()
            writer.writerows(detalle_mo)

    reporte_completo = {
        "fecha_ejecucion": datetime.now().isoformat(timespec="seconds"),
        "chord_url": args.chord_url,
        "cache_chord_solicitada": args.cache,
        "descargas_chord_get": descargas,
        "sqlalchemy": {
            "ruta_db": carga_info["ruta_db"],
            "total_egresos_cargados": carga_info["total_egresos_cargados"],
            "total_mortalidad_cargados": carga_info["total_mortalidad_cargados"],
            "tiempo_carga_db_ms": carga_info["tiempo_carga_db_ms"],
        },
        "informe_egresos": informe_egresos,
        "informe_mortalidad": informe_mort,
    }
    ruta_json.write_text(json.dumps(reporte_completo, ensure_ascii=False, indent=2), encoding="utf-8")

    print(
        f"  SQLAlchemy cargó {carga_info['total_egresos_cargados']:,} egresos + "
        f"{carga_info['total_mortalidad_cargados']:,} registros de mortalidad "
        f"en {carga_info['tiempo_carga_db_ms']} ms"
    )
    print(
        f"  Consulta ORM Egresos {informe_egresos['rango_causas']}: "
        f"{informe_egresos['total_egresos_filtrados']:,} egresos "
        f"({informe_egresos['tiempo_consulta_sqlalchemy_ms']} ms)"
    )
    print("  Totales egresos por año:", informe_egresos["totales_por_anio"])
    print("  Top 5 causas:", informe_egresos["top_causas"][:5])
    print(
        f"  Consulta ORM Mortalidad: {informe_mort['total_registros_mortalidad']:,} registros "
        f"en {informe_mort['total_filas_agrupadas']} grupos ({informe_mort['tiempo_consulta_mortalidad_ms']} ms)"
    )

    archivos_a_subir = [p for p in (ruta_csv_egresos, ruta_csv_mort, ruta_json) if p.exists()]

    # PASO 3 (Opcional): Volver a correr experimentos FIFO/LRU y/o los 3 servicios base
    if args.con_experimentos or args.con_servicios:
        config.FILES_DIR = CHORD_DOWNLOAD_DIR
        mod_jerarquia.FILES_DIR = CHORD_DOWNLOAD_DIR
        mod_shm.FILES_DIR = CHORD_DOWNLOAD_DIR
        mod_buffering.FILES_DIR = CHORD_DOWNLOAD_DIR
        mod_cache.FILES_DIR = CHORD_DOWNLOAD_DIR

        kax_mgr = KaxManager(modo=args.modo)
        try:
            if args.con_servicios:
                print("\n" + "=" * 84)
                print(" [3A/4] EJECUTANDO LOS 3 SERVICIOS BASE SOBRE LOS 4 CSV DE CHORD")
                print("=" * 84)
                r1 = mod_jerarquia.ejecutar_servicio_jerarquia(kax_mgr)
                r2 = mod_shm.ejecutar_servicio_memoria_compartida(kax_mgr)
                r3 = mod_buffering.ejecutar_servicio_buffering(kax_mgr)
                ruta_int = STORE_DIR / "reporte_integral_jerarquia_memoria.json"
                ruta_int.write_text(
                    json.dumps(
                        {
                            "fecha_ejecucion": datetime.now().isoformat(timespec="seconds"),
                            "modo_kax_utilizado": kax_mgr.modo_activo,
                            "tema_5_2_jerarquia_memoria": r1,
                            "tema_5_3_memoria_compartida": r2,
                            "tema_5_4_buffering": r3,
                        },
                        ensure_ascii=False,
                        indent=2,
                    ),
                    encoding="utf-8",
                )
                for n in (
                    "resumen_egresos_x60_x84_shm.json",
                    "reporte_buffering_x60_x84.json",
                    "reporte_integral_jerarquia_memoria.json",
                ):
                    p = STORE_DIR / n
                    if p.exists():
                        archivos_a_subir.append(p)

            if args.con_experimentos:
                print("\n" + "=" * 84)
                print(" [3B/4] EJECUTANDO EXPERIMENTOS DE CACHÉ FIFO/LRU SOBRE LOS CSV DE CHORD")
                print("=" * 84)
                mod_cache.ejecutar_bateria_experimentos_cache(kax_mgr)
                for n in ("resultados_experimento_cache.json", "corridas_experimento_cache.csv"):
                    p = STORE_DIR / n
                    if p.exists():
                        archivos_a_subir.append(p)
        finally:
            kax_mgr.limpiar_todo()

    # PASO 4: Subir los resultados al Chord mediante POST /upload
    if not args.no_subir_resultados:
        print("\n" + "=" * 84)
        print(f" [4/4] GUARDANDO RESULTADOS EN CHORD (POST /upload — {args.metodo})")
        print("=" * 84)
        cliente.subir_lote(archivos_a_subir, metodo=args.metodo)


if __name__ == "__main__":
    main()