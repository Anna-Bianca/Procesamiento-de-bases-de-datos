"""Prepara una copia local verificada del JSONL de entrada."""

import hashlib
import os
from pathlib import Path
import shutil
import time


def checked_sha256(value: str) -> str:
    value = value.lower()
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError("Se esperan 64 dígitos hexadecimales para el SHA-256")
    return value


def stage_input(source: Path, destination: Path, expected_sha256: str, progress, *,
                reserve_bytes: int = 0) -> dict:
    total = source.stat().st_size
    free = shutil.disk_usage(destination.parent).free
    required = total + reserve_bytes
    if free < required:
        raise OSError(f"Espacio insuficiente: {free:,} bytes libres, se requieren {required:,} para copiar y trabajar")

    started = time.monotonic()
    next_update = started + 15
    progress("staging_input", bytes_copied=0, total_bytes=total, free_bytes=free)
    digest = hashlib.sha256()
    copied = 0
    temporary = destination.with_suffix(".partial")
    destination_stream = temporary.open("xb")
    try:
        with destination_stream as dst, source.open("rb") as src:
            for block in iter(lambda: src.read(8 * 1024 * 1024), b""):
                dst.write(block)
                digest.update(block)
                copied += len(block)
                now = time.monotonic()
                if now >= next_update:
                    progress("staging_input", bytes_copied=copied, total_bytes=total)
                    next_update = now + 15
            dst.flush()
            os.fsync(dst.fileno())
        sha256 = digest.hexdigest()
        if copied != total or sha256 != expected_sha256:
            raise ValueError("El tamaño o SHA-256 del JSONL copiado no coincide con la entrada esperada")
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
    return {"bytes": copied, "sha256": sha256, "seconds": time.monotonic() - started}
