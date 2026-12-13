"""Prueba remota de una sola transferencia SQLite grande; limpia sus propios datos."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import os
from pathlib import Path
import sqlite3

from checkpoint_store import RemoteCheckpointStore, sha256_file


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket-id", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--size-mib", type=int, default=480)
    args = parser.parse_args()
    if args.size_mib < 1 or args.size_mib > 1024:
        parser.error("--size-mib debe estar entre 1 y 1024")
    root = Path("/tmp/dedup-transfer-test")
    root.mkdir(parents=True, exist_ok=True)
    source = root / "synthetic.sqlite3"
    if source.exists():
        raise FileExistsError(source)
    print(f"[TEST] Creando SQLite sintético de {args.size_mib} MiB", flush=True)
    with closing(sqlite3.connect(source)) as db:
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("CREATE TABLE payload (id INTEGER PRIMARY KEY, data BLOB NOT NULL)")
        for index in range(args.size_mib // 4):
            db.execute("INSERT INTO payload(data) VALUES (?)", (os.urandom(4 * 1024 * 1024),))
            if (index + 1) % 20 == 0:
                print(f"[TEST] Generados {(index + 1) * 4} MiB", flush=True)
        db.commit()
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise sqlite3.DatabaseError("SQLite sintético inválido")
    store = RemoteCheckpointStore(args.bucket_id, args.prefix, root / "metadata", 1800)
    metadata = {
        "snapshot_version": 2,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "bytes": source.stat().st_size,
        "sha256": sha256_file(source),
        "phase": "transfer_test",
        "indexed_count": 0,
        "verified_checked": 0,
        "apply_count": 0,
    }
    print(f"[TEST] Subiendo {metadata['bytes']:,} bytes", flush=True)
    manifest = store.publish(source, metadata)
    print("[TEST] Descargando y validando el checkpoint publicado", flush=True)
    restored = RemoteCheckpointStore(args.bucket_id, args.prefix, root / "other-metadata", 1800)
    recovered = restored.restore(root / "restore")
    if recovered != manifest or sha256_file(root / "restore/dedup_estado.sqlite3") != metadata["sha256"]:
        raise ValueError("La prueba remota produjo un checkpoint diferente")
    print(f"[TEST] Subida y restauración verificadas: {metadata['sha256']}", flush=True)
    for path in (manifest["database"], manifest["manifest"], f"{store.prefix}/latest.json"):
        store._transfer("delete", path)
    print("[TEST] Archivos sintéticos retirados del bucket", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
