"""
comparar_docker.py
==================
Compara automáticamente los tiempos de ejecución entre el entorno:
  - No contenerizado (nativo en WSL/Ubuntu): store/resultados_nativo.json
  - Contenerizado (Docker):                  store/resultados_docker.json

Genera una tabla comparativa por combinación, calcula el overhead (%) de Docker,
aplica la prueba pareada de Wilcoxon y guarda store/comparacion_nativo_vs_docker.json.
"""

from __future__ import annotations

import json
import statistics
from pathlib import Path

from scipy.stats import wilcoxon

STORE_DIR = Path(__file__).resolve().parent / "store"
RUTA_NATIVO = STORE_DIR / "resultados_nativo.json"
RUTA_DOCKER = STORE_DIR / "resultados_docker.json"
RUTA_SALIDA = STORE_DIR / "comparacion_nativo_vs_docker.json"


def main() -> None:
    if not RUTA_NATIVO.exists() or not RUTA_DOCKER.exists():
        print("[ATENCIÓN] Faltan los archivos de resultados para comparar:")
        print(f"  - Nativo: {RUTA_NATIVO} ({'OK' if RUTA_NATIVO.exists() else 'FALTA'})")
        print(f"  - Docker: {RUTA_DOCKER} ({'OK' if RUTA_DOCKER.exists() else 'FALTA'})")
        return

    nativo = json.loads(RUTA_NATIVO.read_text(encoding="utf-8"))
    docker = json.loads(RUTA_DOCKER.read_text(encoding="utf-8"))

    mapa_nativo = {
        (r["algoritmo"], r["capacidad_slots"], r["carga_trabajo"]): r
        for r in nativo["tabla_21_combinaciones"]
    }
    mapa_docker = {
        (r["algoritmo"], r["capacidad_slots"], r["carga_trabajo"]): r
        for r in docker["tabla_21_combinaciones"]
    }

    filas = []
    vec_nativo_us = []
    vec_docker_us = []

    print("\n" + "=" * 88)
    print(" COMPARACIÓN DE TIEMPOS: NO CONTENERIZADO (NATIVO) vs CONTENERIZADO (DOCKER)")
    print("=" * 88)
    print(f"{'Alg':<5} {'Cap':>4} {'Carga':>8} | {'Nativo (µs)':>12} {'Docker (µs)':>12} | {'Dif. (%)':>9} | {'Tot Nat(ms)':>11} {'Tot Doc(ms)':>11}")
    print("-" * 88)

    for clave, rn in mapa_nativo.items():
        if clave not in mapa_docker:
            continue
        rd = mapa_docker[clave]
        alg, cap, carga = clave

        t_nat = rn["tiempo_respuesta_general_us"]["mediana"]
        t_doc = rd["tiempo_respuesta_general_us"]["mediana"]
        tot_nat = rn["tiempo_total_ms"]["mediana"]
        tot_doc = rd["tiempo_total_ms"]["mediana"]
        diff_pct = ((t_doc - t_nat) / t_nat * 100.0) if t_nat > 0 else 0.0

        vec_nativo_us.append(t_nat)
        vec_docker_us.append(t_doc)

        filas.append({
            "algoritmo": alg,
            "capacidad_slots": cap,
            "carga_trabajo": carga,
            "nativo_resp_mediana_us": t_nat,
            "docker_resp_mediana_us": t_doc,
            "nativo_total_ms": tot_nat,
            "docker_total_ms": tot_doc,
            "overhead_docker_pct": round(diff_pct, 2),
        })

        print(
            f"{alg:<5} {cap:>4} {carga:>8,} | "
            f"{t_nat:>12.3f} {t_doc:>12.3f} | "
            f"{diff_pct:>+8.2f}% | "
            f"{tot_nat:>11.2f} {tot_doc:>11.2f}"
        )

    # Prueba pareada de Wilcoxon entre las 21 medianas nativo vs docker
    diffs = [d - n for n, d in zip(vec_nativo_us, vec_docker_us)]
    if all(abs(x) < 1e-12 for x in diffs):
        w_stat, p_val = 0.0, 1.0
    else:
        w_stat, p_val = wilcoxon(vec_nativo_us, vec_docker_us)

    overhead_mediano_pct = round(statistics.median([f["overhead_docker_pct"] for f in filas]), 2)
    overhead_promedio_pct = round(statistics.mean([f["overhead_docker_pct"] for f in filas]), 2)

    resumen = {
        "n_combinaciones": len(filas),
        "overhead_sha256_nativo_us": nativo["configuracion"]["overhead_sha256_us"],
        "overhead_sha256_docker_us": docker["configuracion"]["overhead_sha256_us"],
        "overhead_docker_mediano_pct": overhead_mediano_pct,
        "overhead_docker_promedio_pct": overhead_promedio_pct,
        "wilcoxon_nativo_vs_docker": {
            "estadistico_w": round(float(w_stat), 4),
            "p_valor": float(f"{p_val:.6e}"),
            "significativo_alpha_0_05": bool(p_val < 0.05),
        },
        "detalle_21_combinaciones": filas,
    }

    RUTA_SALIDA.write_text(json.dumps(resumen, ensure_ascii=False, indent=2), encoding="utf-8")

    print("-" * 88)
    print(f"Overhead mediano de Docker:  {overhead_mediano_pct:+.2f}% (Promedio: {overhead_promedio_pct:+.2f}%)")
    print(f"SHA-256 Nativo vs Docker:    {resumen['overhead_sha256_nativo_us']:.4f} µs vs {resumen['overhead_sha256_docker_us']:.4f} µs")
    print(f"Wilcoxon Nativo vs Docker:   W = {w_stat:.1f}, p = {p_val:.4e} (significativo={p_val < 0.05})")
    print(f"\nComparación guardada en: {RUTA_SALIDA}")


if __name__ == "__main__":
    main()
