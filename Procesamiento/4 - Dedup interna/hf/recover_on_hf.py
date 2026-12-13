"""Valida ambos candidatos antiguos en HF y publica el más avanzado en v2."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

from checkpoint_store import RemoteCheckpointStore, checkpoint_metadata, sha256_file
from recover_checkpoint import recover


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket-id", required=True)
    parser.add_argument("--legacy-prefix", required=True)
    parser.add_argument("--local-source-prefix", required=True)
    parser.add_argument("--input-file", type=Path, required=True)
    args = parser.parse_args()
    root = Path("/tmp/dedup-recovery")
    root.mkdir(parents=True, exist_ok=True)
    store = RemoteCheckpointStore(args.bucket_id, args.legacy_prefix,
                                  root / "transfer", 1800)
    candidates = []
    sources = [
        ("remote-legado", f"{args.legacy_prefix}/latest.sqlite3", None),
        ("local-con-journal", f"{args.local_source_prefix}/dedup_estado.sqlite3",
         f"{args.local_source_prefix}/dedup_estado.sqlite3-journal"),
    ]
    for label, db_key, journal_key in sources:
        source_dir = root / label
        source_dir.mkdir()
        db_path = source_dir / "dedup_estado.sqlite3"
        clean_path = root / f"{label}-validado.sqlite3"
        try:
            print(f"[RECOVERY] Descargando {label}", flush=True)
            store._transfer("download", db_key, db_path)
            if journal_key:
                store._transfer("download", journal_key,
                                source_dir / "dedup_estado.sqlite3-journal")
            result = recover(db_path, clean_path, args.input_file)
            candidates.append((result["indexed_count"], label, clean_path))
            print(f"[RECOVERY] {label} válido: {result['indexed_count']:,} registros", flush=True)
        except Exception as error:
            print(f"[RECOVERY] {label} descartado: {type(error).__name__}: {error}",
                  file=sys.stderr, flush=True)
    if not candidates:
        raise RuntimeError("Ningún candidato pasó la validación; no se publicó un checkpoint")
    count, label, selected = max(candidates)
    metadata = checkpoint_metadata(selected)
    print(f"[RECOVERY] Elegido {label}: {count:,} registros", flush=True)
    manifest = store.publish(selected, metadata)
    verifier = RemoteCheckpointStore(args.bucket_id, args.legacy_prefix,
                                     root / "verify-transfer", 1800)
    restored = verifier.restore(root / "verify-state")
    if restored != manifest or sha256_file(root / "verify-state/dedup_estado.sqlite3") != metadata["sha256"]:
        raise ValueError("La copia v2 remota no coincide con el checkpoint recuperado")
    print(f"[RECOVERY] Checkpoint v2 confirmado: {count:,} registros; "
          f"SHA-256 {metadata['sha256']}; objeto {manifest['database']}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
