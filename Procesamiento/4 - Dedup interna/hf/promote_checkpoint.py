"""Publica en formato v2 un checkpoint recuperado y validado localmente."""

from __future__ import annotations

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from checkpoint_store import RemoteCheckpointStore, checkpoint_metadata, sha256_file
from recover_checkpoint import input_identity


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--input-file", type=Path, required=True)
    parser.add_argument("--bucket-id", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    with closing(sqlite3.connect(args.source)) as db:
        meta = {key: json.loads(value)
                for key, value in db.execute("SELECT key,value FROM meta")}
    identity = input_identity(args.input_file)
    if any(meta.get("input_identity", {}).get(key) != value
           for key, value in identity.items()):
        raise ValueError("La entrada no coincide con el checkpoint")
    if meta.get("max_bucket") != 64 or meta.get("limit") != 0:
        raise ValueError("El checkpoint no corresponde a la auditoría completa")
    metadata = checkpoint_metadata(args.source)
    store = RemoteCheckpointStore(args.bucket_id, args.prefix,
                                  args.work_dir / "metadata", 1800)
    print(f"Publicando checkpoint de {metadata['indexed_count']:,} registros", flush=True)
    manifest = store.publish(args.source, metadata)
    verifier = RemoteCheckpointStore(args.bucket_id, args.prefix,
                                     args.work_dir / "verify-metadata", 1800)
    restored = verifier.restore(args.work_dir / "verify-state")
    if restored != manifest or sha256_file(args.work_dir / "verify-state/dedup_estado.sqlite3") != metadata["sha256"]:
        raise ValueError("La restauración remota no coincidió con el checkpoint local")
    print(f"Checkpoint remoto v2 verificado: {metadata['indexed_count']:,} registros", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
