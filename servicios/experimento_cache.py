"""
servicios/experimento_cache.py
==============================
Batería factorial completa de experimentos (21 combinaciones) para evaluar:
  - Algoritmos: N/A (Sin caché), FIFO y LRU
  - Capacidades de caché: 0 (N/A) y [2, 8, 32] slots
  - Tamaños de carga de trabajo: [1_000, 10_000, 100_000] peticiones
  - Distribución de la traza: Exponencial sobre las claves reales (año:CIE-10)
    de los archivos Egresos 2023–2025 (X60–X84)
  - Llave de caché: Hash SHA-256 (permite observar el overhead de hashing)

Métricas registradas en cada combinación (promedio y mediana sobre las repeticiones):
  1. Hits
  2. Miss
  3. Hit Rate (Hits / (Hits + Miss))
  4. Tiempo lectura (µs)
  5. Tiempo escritura (µs)
  6. Tiempo en hit (µs)
  7. Tiempo en miss (µs)
  8. Tiempo de respuesta general (µs) y tiempo total de la carga (ms)
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import statistics
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
from scipy.stats import friedmanchisquare, wilcoxon

from config import (
    ARCHIVOS_EGRESOS,
    EXP_CAPACIDADES_CACHE,
    EXP_CARGAS_TRABAJO,
    EXP_ESCALA_EXPONENCIAL,
    EXP_REPETICIONES,
    FILES_DIR,
    STORE_DIR,
)
from kax_adapter import KaxManager


# ==============================================================================
# 1. CACHÉ FIFO Y CACHÉ LRU CON LLAVE HASH SHA-256
# ==============================================================================

def _hash_sha256(clave: str) -> str:
    """Genera llave determinista SHA-256 para evitar colisiones (con overhead medible)."""
    return hashlib.sha256(clave.encode("utf-8")).hexdigest()


class CacheFIFO:
    """Caché First-In, First-Out: al llenarse, expulsa el registro más antiguo."""

    def __init__(self, capacidad: int) -> None:
        self.capacidad = capacidad
        self._datos: OrderedDict[str, Any] = OrderedDict()
        self.hits = 0
        self.misses = 0
        self.expulsiones = 0

    def obtener(self, llave_hash: str) -> Any:
        if llave_hash in self._datos:
            self.hits += 1
            return self._datos[llave_hash]
        self.misses += 1
        return None

    def insertar(self, llave_hash: str, valor: Any) -> None:
        if llave_hash in self._datos:
            self._datos[llave_hash] = valor
            return
        if len(self._datos) >= self.capacidad:
            self._datos.popitem(last=False)
            self.expulsiones += 1
        self._datos[llave_hash] = valor

    @property
    def hit_rate(self) -> float:
        total = self.hits + self.misses
        return (self.hits / total * 100.0) if total else 0.0


class CacheLRU:
    """Caché Least Recently Used: al llenarse, expulsa el menos usado recientemente."""

    def __init__(self, capacidad: int) -> None:
        self.capacidad = capacidad
        self._datos: OrderedDict[str, Any] = OrderedDict()
        self.hits = 0
        self.misses = 0
        self.expulsiones = 0

    def obtener(self, llave_hash: str) -> Any:
        if llave_hash in self._datos:
            self.hits += 1
            self._datos.move_to_end(llave_hash)
            return self._datos[llave_hash]
        self.misses += 1
        return None

    def insertar(self, llave_hash: str, valor: Any) -> None:
        if llave_hash in self._datos:
            self._datos.move_to_end(llave_hash)
            self._datos[llave_hash] = valor
            return
        if len(self._datos) >= self.capacidad:
            self._datos.popitem(last=False)
            self.expulsiones += 1
        self._datos[llave_hash] = valor

    @property
    def hit_rate(self) -> float:
        total = self.hits + self.misses
        return (self.hits / total * 100.0) if total else 0.0


# ==============================================================================
# 2. BACKEND DE DATOS X60–X84 (DESDE SHM/KAX) Y TRAZA EXPONENCIAL
# ==============================================================================

def _cargar_indice_epidemiologico(
    kax_mgr: KaxManager,
) -> Tuple[List[str], Dict[str, Tuple[np.ndarray, np.ndarray, np.ndarray]]]:
    """
    Carga los 3 CSV de Egresos mediante Kax (`load_res` -> `getRes`) e indexa
    los arreglos numéricos (EDAD, DIAS_ESTA, SEXO) por cada clave 'anio:CIE10'.
    Esto permite ejecutar hasta 100,000 consultas reales en segundos.
    """
    client = kax_mgr.client
    claves_frecuencia: Dict[str, int] = {}
    indice: Dict[str, Tuple[np.ndarray, np.ndarray, np.ndarray]] = {}

    for nombre in ARCHIVOS_EGRESOS:
        ruta = FILES_DIR / nombre
        if not ruta.exists():
            raise FileNotFoundError(f"Falta '{nombre}' en {FILES_DIR}")
        anio = ruta.stem.replace("Egresos", "").split("_")[0]

        meta = client.load_res(str(ruta))
        hash_id = kax_mgr.extraer_hash(meta)
        kax_mgr.registrar_hash_local(hash_id)
        raw = client.getRes(hash_id)
        if isinstance(raw, str):
            raw = raw.encode("utf-8")

        df = pd.read_csv(io.BytesIO(raw))
        df["CIE3"] = df["CAUSAEXT"].astype(str).str[:3]
        for cod, grupo in df.groupby("CIE3"):
            clave = f"{anio}:{cod}"
            claves_frecuencia[clave] = int(len(grupo))
            edades = grupo["EDAD"].to_numpy(dtype=np.int32)
            estancias = grupo["DIAS_ESTA"].to_numpy(dtype=np.int32)
            sexos = grupo["SEXO"].to_numpy(dtype=np.int8)
            indice[clave] = (edades, estancias, sexos)

    claves_ordenadas = [
        k for k, _ in sorted(claves_frecuencia.items(), key=lambda x: x[1], reverse=True)
    ]
    return claves_ordenadas, indice


def _procesar_consulta_backend(
    indice: Dict[str, Tuple[np.ndarray, np.ndarray, np.ndarray]],
    clave: str,
) -> Dict[str, Any]:
    """Calcula estadísticas reales sobre los registros X60–X84 cuando ocurre un miss."""
    edades, estancias, sexos = indice[clave]
    total = int(edades.size)
    edades_validas = edades[edades != 999]
    edad_prom = float(edades_validas.mean()) if edades_validas.size else 0.0
    estancia_prom = float(estancias.mean()) if total else 0.0
    mujeres = int((sexos == 2).sum())
    return {
        "clave": clave,
        "egresos": total,
        "mujeres": mujeres,
        "edad_prom": round(edad_prom, 2),
        "estancia_prom": round(estancia_prom, 2),
    }


def _generar_traza_exponencial(
    claves: List[str],
    carga: int,
    escala: float,
    semilla: int,
) -> List[str]:
    """Genera `carga` peticiones siguiendo una distribución exponencial."""
    rng = np.random.default_rng(semilla)
    muestras = rng.exponential(scale=escala, size=carga)
    indices = np.clip(muestras.astype(int), 0, len(claves) - 1)
    return [claves[i] for i in indices]


# ==============================================================================
# 3. EJECUCIÓN DE UNA CORRIDA (CON LAS 7 MÉTRICAS + TIEMPO GLOBAL)
# ==============================================================================

def _correr_combinacion(
    algoritmo: str,
    capacidad: int,
    peticiones: List[str],
    indice: Dict[str, Tuple[np.ndarray, np.ndarray, np.ndarray]],
) -> Dict[str, float]:
    """
    Ejecuta una corrida completa para (algoritmo, capacidad, peticiones)
    midiendo en microsegundos (µs) las 7 métricas del diseño experimental.
    """
    cache: Optional[Any] = None
    if algoritmo == "FIFO":
        cache = CacheFIFO(capacidad)
    elif algoritmo == "LRU":
        cache = CacheLRU(capacidad)

    suma_lectura_ns = 0
    suma_escritura_ns = 0
    suma_hit_ns = 0
    suma_miss_ns = 0
    n_hits = 0
    n_misses = 0

    t_global_inicio = time.perf_counter_ns()

    if cache is None:
        # Modo N/A (Sin caché): toda petición es un miss y va directo al backend
        for clave in peticiones:
            t0 = time.perf_counter_ns()
            _ = _procesar_consulta_backend(indice, clave)
            dt = time.perf_counter_ns() - t0
            suma_miss_ns += dt
            n_misses += 1
    else:
        for clave in peticiones:
            t_req_inicio = time.perf_counter_ns()

            # 1) Tiempo de lectura (incluye hash SHA-256 + búsqueda en caché)
            t_lec_inicio = time.perf_counter_ns()
            llave_hash = _hash_sha256(clave)
            valor = cache.obtener(llave_hash)
            t_lec_fin = time.perf_counter_ns()
            suma_lectura_ns += (t_lec_fin - t_lec_inicio)

            if valor is not None:
                n_hits += 1
                suma_hit_ns += (t_lec_fin - t_req_inicio)
            else:
                # 2) Miss: consulta al backend real + escritura en caché
                resultado = _procesar_consulta_backend(indice, clave)
                t_esc_inicio = time.perf_counter_ns()
                cache.insertar(llave_hash, resultado)
                t_esc_fin = time.perf_counter_ns()
                suma_escritura_ns += (t_esc_fin - t_esc_inicio)
                n_misses += 1
                suma_miss_ns += (t_esc_fin - t_req_inicio)

    tiempo_total_ns = time.perf_counter_ns() - t_global_inicio
    total_pet = n_hits + n_misses

    return {
        "hits": float(n_hits),
        "miss": float(n_misses),
        "hit_rate_pct": (n_hits / total_pet * 100.0) if total_pet else 0.0,
        "tiempo_lectura_us": (suma_lectura_ns / total_pet / 1000.0) if (cache is not None and total_pet) else 0.0,
        "tiempo_escritura_us": (suma_escritura_ns / n_misses / 1000.0) if (cache is not None and n_misses) else 0.0,
        "tiempo_en_hit_us": (suma_hit_ns / n_hits / 1000.0) if n_hits else 0.0,
        "tiempo_en_miss_us": (suma_miss_ns / n_misses / 1000.0) if n_misses else 0.0,
        "tiempo_respuesta_general_us": (tiempo_total_ns / total_pet / 1000.0) if total_pet else 0.0,
        "tiempo_total_ms": tiempo_total_ns / 1_000_000.0,
    }


def _medir_overhead_sha256(claves: List[str], n_muestras: int = 10_000) -> float:
    """Mide el costo promedio aislado (en µs) de calcular un hash SHA-256."""
    t0 = time.perf_counter_ns()
    n_claves = len(claves)
    for i in range(n_muestras):
        _hash_sha256(claves[i % n_claves])
    return round((time.perf_counter_ns() - t0) / n_muestras / 1000.0, 4)


# ==============================================================================
# 4. BATERÍA FACTORIAL COMPLETA (21 COMBINACIONES × REPETICIONES)
# ==============================================================================

def ejecutar_bateria_experimentos_cache(kax_mgr: KaxManager) -> Dict[str, Any]:
    """
    Ejecuta la matriz completa de 21 combinaciones:
      - N/A (0 slots) × [1,000, 10,000, 100,000]
      - FIFO ([2, 8, 32] slots) × [1,000, 10,000, 100,000]
      - LRU  ([2, 8, 32] slots) × [1,000, 10,000, 100,000]
    con `EXP_REPETICIONES` repeticiones pareadas (mismas semillas por carga).
    """
    print("\n" + "=" * 78)
    print(" SERVICIO 4 — BATERÍA FACTORIAL DE EXPERIMENTOS (21 COMBINACIONES)")
    print(
        f" Capacidades: {EXP_CAPACIDADES_CACHE} slots | Cargas: {EXP_CARGAS_TRABAJO} | "
        f"Repeticiones: {EXP_REPETICIONES} | Llave: SHA-256 | Traza: Exponencial"
    )
    print("=" * 78)

    claves_ordenadas, indice = _cargar_indice_epidemiologico(kax_mgr)
    overhead_sha256_us = _medir_overhead_sha256(claves_ordenadas)
    print(f"\nUniverso real X60–X84: {len(claves_ordenadas)} claves únicas | Overhead SHA-256: {overhead_sha256_us:.4f} µs/llave")

    # Pre-generamos trazas pareadas por (carga, repeticion) para comparación justa
    trazas_por_carga: Dict[int, List[List[str]]] = {}
    for carga in EXP_CARGAS_TRABAJO:
        trazas_por_carga[carga] = [
            _generar_traza_exponencial(claves_ordenadas, carga, EXP_ESCALA_EXPONENCIAL, semilla=2000 + rep)
            for rep in range(1, EXP_REPETICIONES + 1)
        ]

    # Construimos las 21 combinaciones exactamente en el orden de la matriz factorial
    combinaciones: List[Tuple[str, int, int]] = []
    for carga in EXP_CARGAS_TRABAJO:
        combinaciones.append(("N/A", 0, carga))
    for alg in ("FIFO", "LRU"):
        for cap in EXP_CAPACIDADES_CACHE:
            for carga in EXP_CARGAS_TRABAJO:
                combinaciones.append((alg, cap, carga))

    filas_corridas: List[Dict[str, Any]] = []
    resumen_tabla: List[Dict[str, Any]] = []
    tiempos_por_clave: Dict[Tuple[str, int, int], List[float]] = {}

    print(f"\n{'Alg':<5} {'Cap':>4} {'Carga':>8} | {'HitRate%':>8} | {'Lect(µs)':>8} {'Escr(µs)':>8} | {'Hit(µs)':>8} {'Miss(µs)':>9} | {'Resp(µs)':>9} {'Tot(ms)':>9}")
    print("-" * 96)

    for alg, cap, carga in combinaciones:
        corridas_comb: List[Dict[str, float]] = []
        for rep_idx, traza in enumerate(trazas_por_carga[carga], start=1):
            m = _correr_combinacion(alg, cap, traza, indice)
            corridas_comb.append(m)
            filas_corridas.append({
                "algoritmo": alg,
                "capacidad_slots": cap,
                "carga_trabajo": carga,
                "repeticion": rep_idx,
                **{k: round(v, 4) for k, v in m.items()},
            })

        tiempos_por_clave[(alg, cap, carga)] = [c["tiempo_respuesta_general_us"] for c in corridas_comb]

        def _agg(campo: str) -> Dict[str, float]:
            vals = [c[campo] for c in corridas_comb]
            return {
                "promedio": round(statistics.mean(vals), 4),
                "mediana": round(statistics.median(vals), 4),
                "desv_est": round(statistics.stdev(vals), 4) if len(vals) > 1 else 0.0,
            }

        fila_resumen = {
            "algoritmo": alg,
            "capacidad_slots": cap,
            "carga_trabajo": carga,
            "repeticiones": EXP_REPETICIONES,
            "hits": _agg("hits"),
            "miss": _agg("miss"),
            "hit_rate_pct": _agg("hit_rate_pct"),
            "tiempo_lectura_us": _agg("tiempo_lectura_us"),
            "tiempo_escritura_us": _agg("tiempo_escritura_us"),
            "tiempo_en_hit_us": _agg("tiempo_en_hit_us"),
            "tiempo_en_miss_us": _agg("tiempo_en_miss_us"),
            "tiempo_respuesta_general_us": _agg("tiempo_respuesta_general_us"),
            "tiempo_total_ms": _agg("tiempo_total_ms"),
        }
        resumen_tabla.append(fila_resumen)

        print(
            f"{alg:<5} {cap:>4} {carga:>8,} | "
            f"{fila_resumen['hit_rate_pct']['mediana']:>7.2f}% | "
            f"{fila_resumen['tiempo_lectura_us']['mediana']:>8.3f} "
            f"{fila_resumen['tiempo_escritura_us']['mediana']:>8.3f} | "
            f"{fila_resumen['tiempo_en_hit_us']['mediana']:>8.3f} "
            f"{fila_resumen['tiempo_en_miss_us']['mediana']:>9.3f} | "
            f"{fila_resumen['tiempo_respuesta_general_us']['mediana']:>9.3f} "
            f"{fila_resumen['tiempo_total_ms']['mediana']:>9.2f}"
        )

    # Pruebas de significancia agregadas (pareadas a lo largo de todas las corridas)
    vec_sin_cache: List[float] = []
    vec_fifo: List[float] = []
    vec_lru: List[float] = []
    mejoras_por_escenario: List[Dict[str, Any]] = []

    for cap in EXP_CAPACIDADES_CACHE:
        for carga in EXP_CARGAS_TRABAJO:
            base = tiempos_por_clave[("N/A", 0, carga)]
            fifo = tiempos_por_clave[("FIFO", cap, carga)]
            lru = tiempos_por_clave[("LRU", cap, carga)]
            vec_sin_cache.extend(base)
            vec_fifo.extend(fifo)
            vec_lru.extend(lru)

            med_base = statistics.median(base)
            med_fifo = statistics.median(fifo)
            med_lru = statistics.median(lru)
            mejoras_por_escenario.append({
                "capacidad_slots": cap,
                "carga_trabajo": carga,
                "mejora_fifo_vs_sin_cache_pct": round((med_base - med_fifo) / med_base * 100.0, 2),
                "mejora_lru_vs_sin_cache_pct": round((med_base - med_lru) / med_base * 100.0, 2),
                "mejora_lru_vs_fifo_pct": round((med_fifo - med_lru) / med_fifo * 100.0, 2),
            })

    w_sin_fifo, p_sin_fifo = wilcoxon(vec_sin_cache, vec_fifo)
    w_sin_lru, p_sin_lru = wilcoxon(vec_sin_cache, vec_lru)
    w_fifo_lru, p_fifo_lru = wilcoxon(vec_fifo, vec_lru)
    f_stat, f_p = friedmanchisquare(vec_sin_cache, vec_fifo, vec_lru)

    pruebas = {
        "n_pares_totales": len(vec_sin_cache),
        "friedman_3_modos": {
            "chi2": round(float(f_stat), 4),
            "p_valor": float(f"{f_p:.6e}"),
            "significativo_alpha_0_05": bool(f_p < 0.05),
        },
        "wilcoxon_sin_cache_vs_fifo": {
            "estadistico_w": round(float(w_sin_fifo), 4),
            "p_valor": float(f"{p_sin_fifo:.6e}"),
            "significativo_alpha_0_05": bool(p_sin_fifo < 0.05),
        },
        "wilcoxon_sin_cache_vs_lru": {
            "estadistico_w": round(float(w_sin_lru), 4),
            "p_valor": float(f"{p_sin_lru:.6e}"),
            "significativo_alpha_0_05": bool(p_sin_lru < 0.05),
        },
        "wilcoxon_fifo_vs_lru": {
            "estadistico_w": round(float(w_fifo_lru), 4),
            "p_valor": float(f"{p_fifo_lru:.6e}"),
            "significativo_alpha_0_05": bool(p_fifo_lru < 0.05),
        },
        "mejoras_por_combinacion": mejoras_por_escenario,
    }

    reporte = {
        "configuracion": {
            "combinaciones_totales": len(combinaciones),
            "capacidades_cache": EXP_CAPACIDADES_CACHE,
            "cargas_trabajo": EXP_CARGAS_TRABAJO,
            "repeticiones_por_combinacion": EXP_REPETICIONES,
            "distribucion": "exponencial",
            "escala_exponencial": EXP_ESCALA_EXPONENCIAL,
            "llave_hash": "SHA-256",
            "overhead_sha256_us": overhead_sha256_us,
            "universo_claves_x60_x84": len(claves_ordenadas),
        },
        "tabla_21_combinaciones": resumen_tabla,
        "pruebas_significancia": pruebas,
    }

    ruta_json = STORE_DIR / "resultados_experimento_cache.json"
    ruta_json.write_text(json.dumps(reporte, ensure_ascii=False, indent=2), encoding="utf-8")

    ruta_csv = STORE_DIR / "corridas_experimento_cache.csv"
    with ruta_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(filas_corridas[0].keys()))
        writer.writeheader()
        writer.writerows(filas_corridas)

    print("\n--- PRUEBAS DE SIGNIFICANCIA ESTADÍSTICA (N pares =", pruebas["n_pares_totales"], ") ---")
    print(f"  • Friedman (Sin Caché vs FIFO vs LRU): chi2={pruebas['friedman_3_modos']['chi2']}, p={pruebas['friedman_3_modos']['p_valor']}")
    print(f"  • Wilcoxon Sin Caché vs FIFO: p={pruebas['wilcoxon_sin_cache_vs_fifo']['p_valor']} (significativo={pruebas['wilcoxon_sin_cache_vs_fifo']['significativo_alpha_0_05']})")
    print(f"  • Wilcoxon Sin Caché vs LRU:  p={pruebas['wilcoxon_sin_cache_vs_lru']['p_valor']} (significativo={pruebas['wilcoxon_sin_cache_vs_lru']['significativo_alpha_0_05']})")
    print(f"  • Wilcoxon FIFO vs LRU:       p={pruebas['wilcoxon_fifo_vs_lru']['p_valor']} (significativo={pruebas['wilcoxon_fifo_vs_lru']['significativo_alpha_0_05']})")
    print(f"\nArchivos guardados:\n  - {ruta_json}\n  - {ruta_csv}")

    return reporte
