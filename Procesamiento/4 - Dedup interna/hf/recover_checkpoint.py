"""Recupera y valida una *copia* de un checkpoint SQLite legado.

Si existe un journal, debe haberse copiado junto al archivo SQLite antes de
invocar este script. Nunca pasarle el checkpoint original como --source.
"""

from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import time


def input_identity(path: Path) -> dict:
    size = path.stat().st_size
    with path.open("rb") as stream:
        first = stream.read(65536)
        stream.seek(max(0, size - 65536))
        last = stream.read(65536)
    return {"size": size, "sample": hashlib.sha256(first + last).hexdigest()}


def recover(source: Path, output: Path, input_file: Path,
            max_bucket: int = 64, max_records: int = 0) -> dict:
    if not source.is_file():
        raise FileNotFoundError(source)
    if output.exists() or source.resolve() == output.resolve():
        raise FileExistsError(f"La salida debe ser nueva y distinta de la fuente: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    print(f"Abriendo copia {source}", flush=True)
    with closing(sqlite3.connect(source)) as source_db:
        with closing(sqlite3.connect(output)) as clean_db:
            print("Creando backup SQLite consistente", flush=True)
            last_progress = time.monotonic()
            previous_remaining = None

            def progress(_status: int, remaining: int, total: int) -> None:
                nonlocal last_progress, previous_remaining
                if previous_remaining is None or remaining < previous_remaining:
                    last_progress = time.monotonic()
                    if remaining == 0 or previous_remaining is None or total - remaining > 0:
                        print(f"Backup SQLite: {total - remaining:,}/{total:,} páginas", flush=True)
                elif time.monotonic() - last_progress > 300:
                    raise TimeoutError("El backup SQLite no avanzó durante cinco minutos")
                previous_remaining = remaining

            source_db.backup(clean_db, pages=1024, progress=progress, sleep=0.25)
            print("Validando quick_check", flush=True)
            check = clean_db.execute("PRAGMA quick_check").fetchone()[0]
            if check != "ok":
                raise sqlite3.DatabaseError(f"quick_check falló: {check}")
            meta = {key: json.loads(value)
                    for key, value in clean_db.execute("SELECT key,value FROM meta")}
            actual = clean_db.execute("SELECT COUNT(*) FROM records").fetchone()[0]
            expected_identity = input_identity(input_file)
            stored_identity = meta.get("input_identity") or {}
            if any(stored_identity.get(key) != value
                   for key, value in expected_identity.items()):
                raise ValueError("El checkpoint corresponde a otra entrada")
            if meta.get("max_bucket") != max_bucket or meta.get("limit") != max_records:
                raise ValueError("Configuración incompatible")
            if meta.get("indexed_count") != actual:
                raise ValueError("El contador no coincide con la tabla records")
            if meta.get("phase") not in (None, "indexed", "candidates", "verified", "exported", "applied"):
                raise ValueError(f"Fase desconocida: {meta.get('phase')}")
            result = {
                "source": str(source), "output": str(output), "quick_check": check,
                "indexed_count": actual, "indexed_offset": meta.get("indexed_offset", 0),
                "phase": meta.get("phase"), "max_bucket": meta["max_bucket"],
                "max_records": meta["limit"], "bytes": output.stat().st_size,
            }
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--input-file", type=Path, required=True)
    parser.add_argument("--max-bucket", type=int, default=64)
    parser.add_argument("--max-records", type=int, default=0)
    args = parser.parse_args()
    recover(args.source, args.output, args.input_file, args.max_bucket, args.max_records)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
