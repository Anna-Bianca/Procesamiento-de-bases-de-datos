"""Ejecuta un proceso acotado y conserva sus logs fuera de Hugging Face Jobs."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def atomic_json(path: Path, value: dict) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def diagnostic_prefix(prefix: str) -> str:
    parts = PurePosixPath(prefix.strip("/")).parts
    if len(parts) < 2 or parts[-2] != "diagnosticos" or any(p in (".", "..") for p in parts):
        raise ValueError("La telemetría debe ir a una carpeta diagnosticos/<id> separada")
    return "/".join(parts)


def monitor(command: list[str], output: Path, max_seconds: float, *,
            bucket_id: str | None = None, prefix: str | None = None,
            upload_seconds: float = 60, transfer=None, probe_only: bool = True) -> int:
    if max_seconds <= 0 or upload_seconds <= 0:
        raise ValueError("Los intervalos deben ser positivos")
    if bool(bucket_id) != bool(prefix):
        raise ValueError("bucket-id y diagnostics-prefix deben indicarse juntos")
    if prefix:
        prefix = diagnostic_prefix(prefix)
    output.mkdir(parents=True, exist_ok=True)
    if (output / "run.json").exists() or (output / "probe.log").exists():
        raise FileExistsError("Usá otra carpeta para cada diagnóstico")
    if bucket_id and transfer is None:
        from checkpoint_store import RemoteCheckpointStore
        transfer = RemoteCheckpointStore(bucket_id, prefix, output / "transfer", 30)._transfer

    status = {"status": "running", "probe_only": probe_only, "started_at_utc": utc_now(),
              "job_id": os.environ.get("JOB_ID"), "max_seconds": max_seconds,
              "telemetry_failures": 0}
    lock = threading.Lock()
    console = sys.stdout
    worker = None
    reader = None
    started = None
    result = 1

    with (output / "probe.log").open("w", encoding="utf-8", buffering=1) as log:
        def record(message: str) -> None:
            with lock:
                log.write(f"{utc_now()} {message.rstrip()}\n")
                log.flush()
                console.write(message.rstrip() + "\n")
                console.flush()

        def persist() -> bool:
            status["updated_at_utc"] = utc_now()
            status["worker_running"] = worker is not None and worker.poll() is None
            if started is not None:
                status["worker_elapsed_seconds"] = round(time.monotonic() - started, 3)
            atomic_json(output / "run.json", status)
            if transfer is None:
                return True
            # Xet debe leer archivos estables; no subir el log que sigue creciendo.
            try:
                with tempfile.TemporaryDirectory(dir=output, prefix="upload-") as directory:
                    staging = Path(directory)
                    for name in ("probe.log", "progress.json", "resources.json", "result.json", "run.json"):
                        source = output / name
                        if source.exists():
                            with lock:
                                shutil.copyfile(source, staging / name)
                            transfer("upload", f"{prefix}/{name}", staging / name)
                return True
            except Exception as error:
                status["telemetry_failures"] += 1
                record(f"[TELEMETRIA] No se pudo guardar una actualización: {error}")
                atomic_json(output / "run.json", status)
                return False

        def capture() -> None:
            assert worker is not None and worker.stdout is not None
            try:
                for line in worker.stdout:
                    record(line)
            finally:
                worker.stdout.close()

        def stop_worker() -> None:
            if worker is not None and worker.poll() is None:
                try:
                    if os.name == "nt":
                        # Incluir las transferencias que el worker haya iniciado.
                        subprocess.run(["taskkill", "/PID", str(worker.pid), "/T", "/F"],
                                       capture_output=True, timeout=10)
                    else:
                        os.killpg(worker.pid, signal.SIGTERM)
                except ProcessLookupError:
                    return
                except (OSError, subprocess.TimeoutExpired):
                    worker.kill()
                try:
                    worker.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    if os.name != "nt":
                        os.killpg(worker.pid, signal.SIGKILL)
                    else:
                        worker.kill()
                    worker.wait(timeout=5)

        atomic_json(output / "progress.json", {"phase": "starting", "updated_at_utc": utc_now()})
        try:
            # Persistir antes de descargar o validar el checkpoint.
            if not persist():
                raise RuntimeError("No se pudo guardar la telemetría inicial; no se inició la prueba")
            started = time.monotonic()
            worker = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                      text=True, encoding="utf-8", errors="replace",
                                      start_new_session=os.name != "nt",
                                      creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0)
            reader = threading.Thread(target=capture, daemon=True)
            reader.start()
            next_upload = started + upload_seconds
            while worker.poll() is None:
                now = time.monotonic()
                if now - started >= max_seconds:
                    status["status"] = "timed_out"
                    record(f"[LIMITE] Se alcanzaron {max_seconds:g} segundos; deteniendo la prueba")
                    stop_worker()
                    result = 124
                    break
                if now >= next_upload:
                    persist()
                    next_upload = time.monotonic() + upload_seconds
                time.sleep(0.2)
            else:
                result = worker.returncode
                status["status"] = "completed" if result == 0 else "failed"
        except KeyboardInterrupt:
            status["status"] = "interrupted"
            result = 130
            stop_worker()
        except Exception as error:
            status.update(status="failed", error=str(error))
            record(f"[ERROR] {error}")
            stop_worker()
            result = 1
        finally:
            stop_worker()
            if reader is not None:
                reader.join(timeout=5)
            status.update(finished_at_utc=utc_now(), exit_code=result,
                          worker_exit_code=worker.returncode if worker is not None else None)
            if not persist():
                # Un diagnóstico sin artefactos remotos finales no se presenta como exitoso.
                status["status"] = "telemetry_failed"
                status["exit_code"] = 1
                atomic_json(output / "run.json", status)
                result = 1
    return result
