"""Almacenamiento del lago: carpeta local o S3 / MinIO.

Spark lee y escribe el lago por su cuenta (rutas `s3a://...` o locales). Este módulo
cubre el código Python que no pasa por Spark (la ingesta a Bronze) usando fsspec,
para que funcione igual en local que en MinIO o en AWS S3.

    LAKE_ROOT=data                 -> carpeta local (por defecto)
    LAKE_ROOT=s3a://cedh-lake      -> bucket S3 / MinIO
    S3_ENDPOINT=http://localhost:9000   (solo MinIO; en AWS se deja vacío)
    AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
"""
from __future__ import annotations

import logging
import os
import time
from contextlib import contextmanager

import fsspec

log = logging.getLogger(__name__)

S3_PREFIXES = ("s3a://", "s3://")


def is_s3(root: str) -> bool:
    return str(root).startswith(S3_PREFIXES)


class LakePath(str):
    """Ruta del lago que admite `/` como pathlib pero conserva el esquema.

    pathlib convertiría "s3a://bucket/x" en "s3a:/bucket/x"; esta clase no.
    Al ser un `str`, se pasa tal cual a Spark.
    """

    def __truediv__(self, other) -> "LakePath":
        return LakePath(self.rstrip("/") + "/" + str(other).strip("/"))

    @property
    def name(self) -> str:
        return self.rstrip("/").rsplit("/", 1)[-1]

    @property
    def parent(self) -> "LakePath":
        return LakePath(self.rstrip("/").rsplit("/", 1)[0])


class Storage:
    def __init__(self, root: str):
        self.root = str(root)
        self.remote = is_s3(self.root)
        if self.remote:
            endpoint = os.getenv("S3_ENDPOINT")
            self.fs = fsspec.filesystem(
                "s3",
                key=os.getenv("AWS_ACCESS_KEY_ID"),
                secret=os.getenv("AWS_SECRET_ACCESS_KEY"),
                client_kwargs={"endpoint_url": endpoint} if endpoint else {},
                skip_instance_cache=True,
            )
        else:
            self.fs = fsspec.filesystem("file")

    # -- rutas ---------------------------------------------------------------
    @staticmethod
    def _strip(path) -> str:
        p = str(path)
        for prefix in S3_PREFIXES:
            if p.startswith(prefix):
                return p[len(prefix):]
        return p

    def _scheme(self) -> str:
        return self.root.split("://", 1)[0] + "://"

    # -- operaciones ---------------------------------------------------------
    def ensure_root(self, retries: int = 30, wait: float = 2.0) -> None:
        """Crea el bucket (S3/MinIO) o la carpeta raíz (local) si no existen.

        En S3 reintenta mientras el servidor no responde: con docker compose,
        MinIO puede tardar unos segundos en aceptar conexiones.
        """
        if not self.remote:
            os.makedirs(self.root, exist_ok=True)
            return
        bucket = self._strip(self.root).split("/", 1)[0]
        for attempt in range(1, retries + 1):
            try:
                if not self.fs.exists(bucket):
                    self.fs.mkdir(bucket)
                    log.info("Bucket '%s' creado", bucket)
                return
            except Exception as exc:  # noqa: BLE001 - conexión rechazada, timeout...
                if attempt == retries:
                    raise RuntimeError(f"No se puede conectar con el almacenamiento S3 ({exc})") from exc
                log.info("Esperando al almacenamiento S3 (%d/%d)...", attempt, retries)
                time.sleep(wait)
                self.fs.invalidate_cache()

    def exists(self, path) -> bool:
        return self.fs.exists(self._strip(path))

    def size(self, path) -> int:
        return self.fs.size(self._strip(path))

    def glob(self, pattern) -> list[str]:
        """Rutas que cumplen el patrón, ordenadas y con su esquema (s3a://...)."""
        hits = sorted(self.fs.glob(self._strip(pattern)))
        hits = [h for h in hits if not h.endswith(".tmp")]
        return [self._scheme() + h for h in hits] if self.remote else hits

    @contextmanager
    def open_write(self, path, mode: str = "wb", **kwargs):
        """Escritura atómica.

        Local: se escribe en un temporal y se renombra (nunca queda un fichero a medias).
        S3: cada objeto se sube con un único PUT, que ya es atómico.
        """
        p = self._strip(path)
        if self.remote:
            with self.fs.open(p, mode, **kwargs) as fh:
                yield fh
            self.fs.invalidate_cache()
        else:
            os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
            tmp = p + ".tmp"
            try:
                with open(tmp, mode, **kwargs) as fh:
                    yield fh
                os.replace(tmp, p)
            finally:
                if os.path.exists(tmp):
                    os.remove(tmp)
