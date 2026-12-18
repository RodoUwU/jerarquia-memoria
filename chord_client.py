"""
chord_client.py
===============
Cliente HTTP para interactuar con el anillo distribuido Chord del curso.

Implementa exactamente los endpoints definidos por la API del servidor Chord:
  1. POST /upload (Opción A: multipart/form-data con campo 'file')
     - Guarda el archivo con su nombre base.
     - Responde 201 con JSON: {"name", "size", "owner", "hops"}.

  2. POST /upload?name=<nombre> (Opción B: cuerpo crudo / --data-binary)
     - Envía los bytes crudos del archivo y el nombre en el query param 'name'.
     - Responde 201 con JSON: {"name", "size", "owner", "hops"}.

  3. GET /upload/{name}[?cache=lru|fifo|none]
     - Recupera los bytes del archivo desde el anillo Chord.
     - Responde 200 con los bytes y los encabezados:
         * X-Chord-Owner
         * X-Chord-Hops
         * X-Chord-Cache-Hit
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import requests

from config import CHORD_BASE_URL, CHORD_TIMEOUT_SEG


class ChordClient:
    """Cliente sencillo y reutilizable para subir y descargar archivos del anillo Chord."""

    POLITICAS_VALIDAS = ("lru", "fifo", "none")

    def __init__(self, base_url: str = CHORD_BASE_URL, timeout: int = CHORD_TIMEOUT_SEG) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()

    # ------------------------------------------------------------------
    # POST /upload — Opción A: multipart/form-data (campo 'file')
    # ------------------------------------------------------------------
    def subir_archivo_multipart(
        self,
        ruta_local: Path,
        nombre_remoto: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Sube un archivo al Chord usando POST /upload con multipart/form-data (Opción A).
        El nombre guardado en Chord será el nombre base del archivo enviado.
        """
        ruta = Path(ruta_local)
        if not ruta.exists():
            raise FileNotFoundError(f"No existe el archivo local para subir a Chord: {ruta}")

        nombre = nombre_remoto or ruta.name
        url = f"{self.base_url}/upload"

        t0 = time.perf_counter()
        with ruta.open("rb") as f:
            resp = self.session.post(
                url,
                files={"file": (nombre, f, "application/octet-stream")},
                timeout=self.timeout,
            )
        latencia_ms = (time.perf_counter() - t0) * 1000.0

        if resp.status_code not in (200, 201):
            raise RuntimeError(
                f"Error POST {url} (multipart) para '{nombre}': "
                f"HTTP {resp.status_code} -> {resp.text[:300]}"
            )

        data = resp.json()
        return {
            "operacion": "POST_multipart",
            "status_code": resp.status_code,
            "name": data.get("name", nombre),
            "size": data.get("size", ruta.stat().st_size),
            "owner": data.get("owner"),
            "hops": data.get("hops"),
            "latencia_ms": round(latencia_ms, 3),
        }

    # ------------------------------------------------------------------
    # POST /upload?name=<nombre> — Opción B: cuerpo crudo (--data-binary)
    # ------------------------------------------------------------------
    def subir_bytes_crudo(
        self,
        contenido: bytes,
        nombre_remoto: str,
    ) -> Dict[str, Any]:
        """
        Sube contenido en bytes al Chord usando POST /upload?name=<nombre>
        con cuerpo crudo (equivalente a curl --data-binary, Opción B).
        """
        if not nombre_remoto:
            raise ValueError("El parámetro 'nombre_remoto' es obligatorio para POST con cuerpo crudo.")

        url = f"{self.base_url}/upload"
        t0 = time.perf_counter()
        resp = self.session.post(
            url,
            params={"name": nombre_remoto},
            data=contenido,
            headers={"Content-Type": "application/octet-stream"},
            timeout=self.timeout,
        )
        latencia_ms = (time.perf_counter() - t0) * 1000.0

        if resp.status_code not in (200, 201):
            raise RuntimeError(
                f"Error POST {url}?name={nombre_remoto} (binary): "
                f"HTTP {resp.status_code} -> {resp.text[:300]}"
            )

        data = resp.json()
        return {
            "operacion": "POST_binary",
            "status_code": resp.status_code,
            "name": data.get("name", nombre_remoto),
            "size": data.get("size", len(contenido)),
            "owner": data.get("owner"),
            "hops": data.get("hops"),
            "latencia_ms": round(latencia_ms, 3),
        }

    def subir_archivo(
        self,
        ruta_local: Path,
        metodo: str = "multipart",
        nombre_remoto: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Sube un archivo al Chord eligiendo Opción A ('multipart') u Opción B ('binary').
        """
        ruta = Path(ruta_local)
        nombre = nombre_remoto or ruta.name
        if metodo == "binary":
            return self.subir_bytes_crudo(ruta.read_bytes(), nombre_remoto=nombre)
        return self.subir_archivo_multipart(ruta, nombre_remoto=nombre)

    # ------------------------------------------------------------------
    # GET /upload/{name}[?cache=lru|fifo|none]
    # ------------------------------------------------------------------
    def descargar_archivo(
        self,
        nombre: str,
        cache: Optional[str] = None,
        ruta_destino: Optional[Path] = None,
    ) -> Dict[str, Any]:
        """
        Recupera un archivo por nombre desde el anillo Chord usando GET /upload/{name}.
        Acepta política opcional de caché: 'lru', 'fifo' o 'none'.
        Lee los encabezados X-Chord-Owner, X-Chord-Hops y X-Chord-Cache-Hit.
        """
        params: Dict[str, str] = {}
        if cache:
            cache_norm = cache.strip().lower()
            if cache_norm not in self.POLITICAS_VALIDAS:
                raise ValueError(
                    f"Política de caché inválida '{cache}'. Usa: {', '.join(self.POLITICAS_VALIDAS)}."
                )
            params["cache"] = cache_norm

        url = f"{self.base_url}/upload/{quote(nombre, safe='')}"
        t0 = time.perf_counter()
        resp = self.session.get(url, params=params or None, timeout=self.timeout)
        latencia_ms = (time.perf_counter() - t0) * 1000.0

        if resp.status_code != 200:
            raise RuntimeError(
                f"Error GET {url} (cache={cache or 'default'}): "
                f"HTTP {resp.status_code} -> {resp.text[:300]}"
            )

        contenido = resp.content
        if ruta_destino is not None:
            destino = Path(ruta_destino)
            destino.parent.mkdir(parents=True, exist_ok=True)
            destino.write_bytes(contenido)

        hops_raw = resp.headers.get("X-Chord-Hops")
        try:
            hops_val: Any = int(hops_raw) if hops_raw is not None else None
        except ValueError:
            hops_val = hops_raw

        return {
            "operacion": "GET",
            "status_code": resp.status_code,
            "name": nombre,
            "cache_solicitada": cache or "default",
            "size": len(contenido),
            "owner": resp.headers.get("X-Chord-Owner"),
            "hops": hops_val,
            "cache_hit": resp.headers.get("X-Chord-Cache-Hit"),
            "latencia_ms": round(latencia_ms, 3),
            "ruta_local": str(ruta_destino) if ruta_destino is not None else None,
            "contenido": contenido,
        }

    # ------------------------------------------------------------------
    # Operaciones por lote para archivos de prueba y resultados
    # ------------------------------------------------------------------
    def subir_lote(
        self,
        rutas: List[Path],
        metodo: str = "multipart",
    ) -> List[Dict[str, Any]]:
        """Sube varios archivos al Chord e imprime el resumen de cada carga."""
        resultados: List[Dict[str, Any]] = []
        for ruta in rutas:
            info = self.subir_archivo(ruta, metodo=metodo)
            print(
                f"  [POST {info['status_code']}] {info['name']} "
                f"({info['size']:,} bytes) -> owner={info['owner']}, "
                f"hops={info['hops']}, tiempo={info['latencia_ms']} ms"
            )
            resultados.append(info)
        return resultados

    def descargar_lote(
        self,
        nombres: List[str],
        carpeta_destino: Path,
        cache: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Descarga varios archivos por nombre desde Chord hacia `carpeta_destino`."""
        carpeta_destino.mkdir(parents=True, exist_ok=True)
        resultados: List[Dict[str, Any]] = []
        for nombre in nombres:
            destino = carpeta_destino / Path(nombre).name
            info = self.descargar_archivo(nombre=nombre, cache=cache, ruta_destino=destino)
            print(
                f"  [GET  {info['status_code']}] {info['name']} "
                f"({info['size']:,} bytes) -> owner={info['owner']}, "
                f"hops={info['hops']}, cache_hit={info['cache_hit']}, "
                f"tiempo={info['latencia_ms']} ms"
            )
            # Omitimos los bytes crudos en el resumen JSON para no inflar el reporte
            resumen = {k: v for k, v in info.items() if k != "contenido"}
            resultados.append(resumen)
        return resultados
