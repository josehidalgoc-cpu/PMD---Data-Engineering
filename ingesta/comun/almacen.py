"""Acceso a HDFS (WebHDFS) o a un directorio local con la misma interfaz.

* `HDFS_URI=hdfs://namenode:9000` -> WebHDFS en `WEBHDFS_URL` (por defecto http://namenode:9870).
* `HDFS_URI=file:///ruta/local`   -> sistema de archivos local (desarrollo y pruebas).
Las rutas lógicas siempre empiezan por "/" (p. ej. "/raw/msp/pdf/archivo.pdf").
"""
from __future__ import annotations

import os
from pathlib import Path

import requests


class Almacen:
    def __init__(self, hdfs_uri: str | None = None, webhdfs_url: str | None = None, usuario: str = "root"):
        self.uri = hdfs_uri or os.getenv("HDFS_URI", "hdfs://namenode:9000")
        self.web = (webhdfs_url or os.getenv("WEBHDFS_URL", "http://namenode:9870")).rstrip("/")
        self.usuario = usuario
        self.local = self.uri.startswith("file://")
        self.raiz = Path(self.uri[len("file://"):]) if self.local else None

    # --- locales ---
    def _p(self, ruta: str) -> Path:
        return self.raiz / ruta.lstrip("/")

    # --- WebHDFS ---
    def _url(self, ruta: str, op: str, **kw) -> str:
        q = "&".join(f"{k}={v}" for k, v in {"op": op, "user.name": self.usuario, **kw}.items())
        return f"{self.web}/webhdfs/v1{ruta}?{q}"

    def mkdirs(self, ruta: str) -> None:
        if self.local:
            self._p(ruta).mkdir(parents=True, exist_ok=True)
        else:
            requests.put(self._url(ruta, "MKDIRS"), timeout=30).raise_for_status()

    def escribir(self, ruta: str, datos: bytes) -> None:
        if self.local:
            p = self._p(ruta)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(datos)
            return
        r = requests.put(self._url(ruta, "CREATE", overwrite="true"), allow_redirects=False, timeout=30)
        if r.status_code not in (307, 201):
            r.raise_for_status()
        destino = r.headers.get("Location", r.url) if r.status_code == 307 else r.url
        requests.put(destino, data=datos, timeout=600).raise_for_status()

    def leer(self, ruta: str) -> bytes:
        if self.local:
            return self._p(ruta).read_bytes()
        r = requests.get(self._url(ruta, "OPEN"), timeout=600)
        r.raise_for_status()
        return r.content

    def existe(self, ruta: str) -> bool:
        if self.local:
            return self._p(ruta).exists()
        r = requests.get(self._url(ruta, "GETFILESTATUS"), timeout=30)
        return r.status_code == 200

    def listar(self, ruta: str, recursivo: bool = False) -> list[str]:
        """Rutas lógicas de archivos (no directorios) bajo `ruta`."""
        if self.local:
            base = self._p(ruta)
            if not base.exists():
                return []
            it = base.rglob("*") if recursivo else base.glob("*")
            return sorted("/" + str(p.relative_to(self.raiz)) for p in it if p.is_file())
        r = requests.get(self._url(ruta, "LISTSTATUS"), timeout=60)
        if r.status_code == 404:
            return []
        r.raise_for_status()
        out: list[str] = []
        for st in r.json()["FileStatuses"]["FileStatus"]:
            hijo = f"{ruta.rstrip('/')}/{st['pathSuffix']}"
            if st["type"] == "DIRECTORY":
                if recursivo:
                    out += self.listar(hijo, True)
            else:
                out.append(hijo)
        return sorted(out)

    def uri_spark(self, ruta: str) -> str:
        """Ruta completa para Spark (hdfs://... o file://...)."""
        return (self.uri.rstrip("/") + "/" + ruta.lstrip("/"))
