"""Transferencias de checkpoints con la API oficial de Hugging Face Buckets.

Se ejecuta como proceso hijo para que el Job pueda limitar el tiempo de red.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from huggingface_hub import batch_bucket_files, download_bucket_files, get_token, list_bucket_tree


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("upload", "download", "stat", "list", "delete"))
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--remote", required=True)
    parser.add_argument("--local", type=Path)
    args = parser.parse_args()
    token = os.environ.get("HF_TOKEN") or get_token()
    if not token:
        parser.error("Falta el secreto HF_TOKEN")
    if args.operation in ("upload", "download") and args.local is None:
        parser.error("--local es obligatorio para subir o descargar")

    if args.operation == "upload":
        batch_bucket_files(args.bucket, add=[(args.local, args.remote)], token=token)
    elif args.operation == "download":
        args.local.parent.mkdir(parents=True, exist_ok=True)
        download_bucket_files(
            args.bucket, [(args.remote, args.local)],
            raise_on_missing_files=True, token=token,
        )
    elif args.operation == "stat":
        files = list_bucket_tree(args.bucket, prefix=args.remote, recursive=True, token=token)
        match = next((item for item in files
                      if item.type == "file" and item.path == args.remote), None)
        if match is None:
            raise FileNotFoundError(args.remote)
        print(json.dumps({"path": match.path, "size": match.size}))
    elif args.operation == "list":
        files = list_bucket_tree(args.bucket, prefix=args.remote, recursive=True, token=token)
        print(json.dumps([{"path": item.path, "size": item.size}
                          for item in files if item.type == "file"]))
    else:
        batch_bucket_files(args.bucket, delete=[args.remote], token=token)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
