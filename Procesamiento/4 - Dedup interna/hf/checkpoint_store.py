"""Publicación y restauración verificadas de checkpoints en Storage Buckets."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import uuid

from huggingface_hub import get_token


TRANSFER = Path(__file__).with_name("checkpoint_transfer.py")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def checkpoint_metadata(path: Path) -> dict:
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise sqlite3.DatabaseError(f"Snapshot inválido: {path}")
        meta = {key: json.loads(value)
                for key, value in db.execute("SELECT key,value FROM meta")}
        count = db.execute("SELECT COUNT(*) FROM records").fetchone()[0]
        if count != meta.get("indexed_count"):
            raise ValueError("El contador del checkpoint no coincide con records")
    return {
        "snapshot_version": 2,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "bytes": path.stat().st_size,
        "sha256": sha256_file(path),
        "phase": meta.get("phase"),
        "indexed_count": count,
        "verified_checked": meta.get("verified_checked", 0),
        "verified_last": meta.get("verified_last", [0, 0]),
        "apply_count": meta.get("apply_count", 0),
    }


class RemoteCheckpointStore:
    def __init__(self, bucket_id: str, prefix: str, scratch_dir: Path,
                 timeout_seconds: int = 1800):
        if not bucket_id or not prefix or timeout_seconds < 1:
            raise ValueError("Bucket, prefijo y tiempo máximo son obligatorios")
        self.bucket_id = bucket_id
        self.prefix = prefix.strip("/")
        self.scratch_dir = scratch_dir
        self.timeout_seconds = timeout_seconds
        self.current: dict | None = None
        self.protected_files: set[str] = set()
        self.scratch_dir.mkdir(parents=True, exist_ok=True)

    def _transfer(self, operation: str, remote: str, local: Path | None = None):
        command = [sys.executable, str(TRANSFER), operation,
                   "--bucket", self.bucket_id, "--remote", remote]
        if local is not None:
            command.extend(("--local", str(local)))
        timeout = self.timeout_seconds if operation in ("upload", "download") else 120
        try:
            result = subprocess.run(command, capture_output=True, text=True,
                                    timeout=timeout, check=True)
        except subprocess.TimeoutExpired as error:
            raise TimeoutError(
                f"Transferencia {operation} de {remote} excedió {timeout} s"
            ) from error
        except subprocess.CalledProcessError as error:
            detail = (error.stderr or error.stdout or "error desconocido").strip()
            raise RuntimeError(f"Transferencia {operation} de {remote}: {detail}") from error
        return json.loads(result.stdout) if operation in ("stat", "list") else None

    def _json_from_bucket(self, remote: str) -> dict:
        target = self.scratch_dir / f"metadata-{uuid.uuid4().hex}.json"
        try:
            self._transfer("download", remote, target)
            value = json.loads(target.read_text(encoding="utf-8"))
            if not isinstance(value, dict):
                raise ValueError(f"Manifiesto inválido: {remote}")
            return value
        finally:
            target.unlink(missing_ok=True)

    def read_json(self, remote: str) -> dict:
        """Lee metadatos pequeños del bucket; propaga errores de red o formato."""
        return self._json_from_bucket(remote)

    def write_json(self, remote: str, value: dict) -> None:
        """Publica un JSON estable sin exponer archivos que siguen cambiando."""
        temporary = self.scratch_dir / f"publish-{uuid.uuid4().hex}.json"
        try:
            temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            self._transfer("upload", remote, temporary)
        finally:
            temporary.unlink(missing_ok=True)

    def upload_file(self, remote: str, local: Path) -> None:
        """Sube un archivo estable mediante el transporte con timeout."""
        self._transfer("upload", remote, local)

    def stat_file(self, remote: str) -> dict:
        """Consulta tamaño y ruta sin descargar el archivo."""
        return self._transfer("stat", remote)

    def list_files(self, prefix: str) -> list[dict]:
        """Lista archivos; un prefijo vacío no se confunde con una falla de red."""
        return self._transfer("list", prefix)

    @staticmethod
    def _validate_file(path: Path, manifest: dict) -> None:
        if (manifest.get("snapshot_version") != 2 or
                not isinstance(manifest.get("bytes"), int) or
                not isinstance(manifest.get("sha256"), str) or
                not isinstance(manifest.get("indexed_count"), int)):
            raise ValueError("Manifiesto v2 incompleto")
        if path.stat().st_size != manifest["bytes"]:
            raise ValueError("Tamaño del checkpoint incompatible con el manifiesto")
        if sha256_file(path) != manifest["sha256"]:
            raise ValueError("SHA-256 del checkpoint incompatible con el manifiesto")
        with closing(sqlite3.connect(path)) as db:
            if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                raise sqlite3.DatabaseError("El checkpoint descargado no pasó quick_check")

    def restore(self, state_dir: Path) -> dict | None:
        destination = state_dir / "dedup_estado.sqlite3"
        if destination.exists():
            return None
        state_dir.mkdir(parents=True, exist_ok=True)
        pointer = f"{self.prefix}/latest.json"
        candidates: list[tuple[str, dict]] = []
        try:
            candidates.append((pointer, self._json_from_bucket(pointer)))
        except (RuntimeError, ValueError, OSError, TimeoutError) as error:
            print(f"[HF] No se pudo usar {pointer}: {error}", file=sys.stderr, flush=True)
        try:
            available_manifests = self._transfer("list", f"{self.prefix}/manifests/")
        except (RuntimeError, OSError, TimeoutError) as error:
            print(f"[HF] No se pudieron listar manifiestos: {error}",
                  file=sys.stderr, flush=True)
            available_manifests = []
        for item in sorted(available_manifests,
                           key=lambda item: item["path"], reverse=True):
            try:
                candidates.append((item["path"], self._json_from_bucket(item["path"])))
            except (RuntimeError, ValueError, OSError, TimeoutError):
                continue
        seen = set()
        for manifest_path, manifest in candidates:
            remote = manifest.get("database")
            if not isinstance(remote, str) or remote in seen or not remote.startswith(f"{self.prefix}/snapshots/"):
                continue
            seen.add(remote)
            temporary = destination.with_name(f".{destination.name}.restore-{uuid.uuid4().hex}")
            try:
                self._transfer("download", remote, temporary)
                self._validate_file(temporary, manifest)
                os.replace(temporary, destination)
                self.current = {**manifest, "manifest": manifest.get("manifest", manifest_path)}
                print(f"[HF] Checkpoint restaurado: {remote}; "
                      f"{manifest['indexed_count']:,} registros", file=sys.stderr, flush=True)
                return manifest
            except (RuntimeError, ValueError, KeyError, TypeError, OSError,
                    sqlite3.Error, TimeoutError) as error:
                print(f"[HF] Se descartó {remote}: {error}", file=sys.stderr, flush=True)
            finally:
                temporary.unlink(missing_ok=True)

        # Compatibilidad con la ejecución detenida: el manifiesto v1 no es fiable.
        legacy = f"{self.prefix}/latest.sqlite3"
        try:
            self._transfer("stat", legacy)
        except (RuntimeError, OSError, TimeoutError):
            return None
        temporary = destination.with_name(f".{destination.name}.legacy-{uuid.uuid4().hex}")
        try:
            self._transfer("download", legacy, temporary)
            metadata = checkpoint_metadata(temporary)
            os.replace(temporary, destination)
            print(f"[HF] Checkpoint legado validado: {metadata['indexed_count']:,} registros",
                  file=sys.stderr, flush=True)
            return metadata
        finally:
            temporary.unlink(missing_ok=True)

    def restore_snapshot(self, state_dir: Path, manifest_path: str, sha256: str) -> dict:
        """Restaura un snapshot inmutable concreto, sin usar latest ni alternativas."""
        manifests = f"{self.prefix}/manifests/"
        if not manifest_path.startswith(manifests) or "/" in manifest_path[len(manifests):]:
            raise ValueError("El manifiesto no pertenece al prefijo esperado")
        manifest = self._json_from_bucket(manifest_path)
        remote = manifest.get("database")
        snapshots = f"{self.prefix}/snapshots/"
        if (manifest.get("sha256") != sha256 or not isinstance(remote, str)
                or not remote.startswith(snapshots) or "/" in remote[len(snapshots):]):
            raise ValueError("El snapshot no coincide con la ruta o el SHA-256 esperado")
        state_dir.mkdir(parents=True, exist_ok=True)
        destination = state_dir / "dedup_estado.sqlite3"
        if destination.exists():
            raise FileExistsError(destination)
        temporary = destination.with_name(f".{destination.name}.restore-{uuid.uuid4().hex}")
        try:
            self._transfer("download", remote, temporary)
            self._validate_file(temporary, manifest)
            os.replace(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)
        return manifest

    def publish(self, local_db: Path, metadata: dict, *, validate_upload=None,
                expected_current_sha: str | None = None) -> dict:
        if not (os.environ.get("HF_TOKEN") or get_token()):
            raise RuntimeError("Falta HF_TOKEN para publicar checkpoints")
        identifier = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:12]
        remote_db = f"{self.prefix}/snapshots/{identifier}.sqlite3"
        remote_manifest = f"{self.prefix}/manifests/{identifier}.json"
        manifest = {**metadata, "snapshot_version": 2,
                    "database": remote_db, "manifest": remote_manifest}
        if local_db.stat().st_size != manifest["bytes"] or sha256_file(local_db) != manifest["sha256"]:
            raise ValueError("El snapshot local cambió antes de subirlo")
        manifest_file = self.scratch_dir / f"{identifier}.json"
        manifest_file.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
                                 encoding="utf-8")
        previous = self.current
        try:
            self._transfer("upload", remote_db, local_db)
            if self._transfer("stat", remote_db)["size"] != manifest["bytes"]:
                raise ValueError("El bucket informó un tamaño diferente al del snapshot")
            if validate_upload is not None:
                validate_upload(manifest)
            if expected_current_sha is not None:
                current = self._json_from_bucket(f"{self.prefix}/latest.json")
                if current.get("sha256") != expected_current_sha:
                    raise ValueError("El checkpoint oficial cambió durante el tramo")
            self._transfer("upload", remote_manifest, manifest_file)
            self._transfer("upload", f"{self.prefix}/latest.json", manifest_file)
            if self._json_from_bucket(f"{self.prefix}/latest.json") != manifest:
                raise ValueError("El manifiesto publicado no coincide")
            self.current = manifest
        finally:
            manifest_file.unlink(missing_ok=True)
        if previous and previous.get("snapshot_version") == 2:
            for obsolete in (previous.get("database"), previous.get("manifest")):
                if obsolete and obsolete not in self.protected_files and obsolete.startswith((f"{self.prefix}/snapshots/",
                                                     f"{self.prefix}/manifests/")):
                    try:
                        self._transfer("delete", obsolete)
                    except (RuntimeError, TimeoutError) as error:
                        print(f"[HF] Aviso: no se pudo retirar {obsolete}: {error}",
                              file=sys.stderr, flush=True)
        return manifest
