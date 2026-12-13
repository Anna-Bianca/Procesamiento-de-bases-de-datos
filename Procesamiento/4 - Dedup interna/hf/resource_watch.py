"""Mide los archivos de trabajo y la memoria total de un Job Linux."""

from contextlib import contextmanager
import os
from pathlib import Path
import shutil
from threading import Event, Lock, Thread
import time

from job_monitor import atomic_json, utc_now


DISK_BYTES = 40_000_000_000
RAM_BYTES = 28_000_000_000
DISK_MARGIN = 2_000_000_000
RAM_MARGIN = 1_000_000_000


def memory_group() -> Path:
    root = Path("/sys/fs/cgroup")
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if line.startswith("0::"):
            group = root / line[3:].lstrip("/")
            if (group / "memory.current").is_file():
                return group
    if (root / "memory.current").is_file():
        return root
    raise RuntimeError("No se pudo identificar la memoria del contenedor con cgroup v2")


def allocated_bytes(directory: Path) -> int:
    used = 0
    seen = set()
    for root, _dirs, files in os.walk(directory):
        for name in files:
            try:
                stat = (Path(root) / name).lstat()
            except FileNotFoundError:
                continue
            key = (stat.st_dev, stat.st_ino)
            if stat.st_ino and key in seen:
                continue
            seen.add(key)
            used += getattr(stat, "st_blocks", (stat.st_size + 511) // 512) * 512
    return used


class ResourceWatch:
    def __init__(self, directory: Path, *, group: Path | None = None):
        self.directory = directory
        self.group = group if group is not None else memory_group()
        self.peaks = {}
        self.phase = "starting"
        self.latest = {}
        self.lock = Lock()
        self.stop = Event()
        self.failure = None
        self.thread = Thread(target=self._loop, daemon=True)

    def _sample(self):
        with self.lock:
            stats = dict(line.split() for line in (self.group / "memory.stat").read_text().splitlines())
            current = int((self.group / "memory.current").read_text())
            self.latest = {
                "disk_bytes": allocated_bytes(self.directory),
                "filesystem_free_bytes": shutil.disk_usage(self.directory).free,
                "memory_bytes": current,
                "anon_bytes": int(stats["anon"]), "file_bytes": int(stats["file"]),
            }
            phase_peaks = self.peaks.setdefault(self.phase, {})
            for name, value in self.latest.items():
                if name == "filesystem_free_bytes":
                    phase_peaks[name] = min(phase_peaks.get(name, value), value)
                else:
                    phase_peaks[name] = max(phase_peaks.get(name, 0), value)

    def _loop(self):
        next_report = 0.0
        while not self.stop.wait(1):
            try:
                self._sample()
                now = time.monotonic()
                if now >= next_report:
                    atomic_json(self.directory / "resources.json", {
                        **self.report(), "phase": self.phase, "current": self.latest,
                        "updated_at_utc": utc_now(),
                    })
                    next_report = now + 10
                if (self.latest["memory_bytes"] >= RAM_BYTES - 4_000_000_000 and
                        self.latest["file_bytes"] >= 4_000_000_000):
                    self._drop_clean_file_cache()
            except (OSError, ValueError, KeyError) as error:
                self.failure = error
                return

    def _drop_clean_file_cache(self):
        if not hasattr(os, "posix_fadvise"):
            return
        for path in self.directory.rglob("*"):
            try:
                if not path.is_file() or path.stat().st_size < 64 * 1024 * 1024:
                    continue
                with path.open("rb") as stream:
                    os.posix_fadvise(stream.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            except OSError:
                continue  # El archivo puede haber sido renombrado o liberado por el worker.

    def __enter__(self):
        if not (self.group / "memory.peak").is_file():
            raise RuntimeError("El contenedor no expone el pico de RAM")
        self._sample()
        self.thread.start()
        return self

    def __exit__(self, *_args):
        self.stop.set()
        self.thread.join()

    @contextmanager
    def measure(self, phase):
        with self.lock:
            previous = self.phase
            self.phase = phase
        self._sample()
        try:
            yield
        finally:
            self._sample()
            with self.lock:
                self.phase = previous

    def near_limit(self):
        return (self.failure is not None
                or self.latest["disk_bytes"] >= DISK_BYTES - DISK_MARGIN
                or self.latest["memory_bytes"] >= RAM_BYTES - RAM_MARGIN
                or self.latest["filesystem_free_bytes"] < DISK_MARGIN)

    def reserve_disk(self, additional: int):
        self._sample()
        if (self.latest["disk_bytes"] + additional >= DISK_BYTES - DISK_MARGIN
                or self.latest["filesystem_free_bytes"] < additional + DISK_MARGIN):
            raise OSError(f"Espacio insuficiente para reservar {additional:,} bytes dentro del presupuesto")

    def report(self):
        self._sample()
        if self.failure:
            raise RuntimeError("Se perdió el monitoreo de recursos") from self.failure
        with self.lock:
            phases = {name: values.copy() for name, values in self.peaks.items()}
        kernel_peak = self.group / "memory.peak"
        if not kernel_peak.is_file():
            raise RuntimeError("El contenedor no expone el pico de RAM")
        return {
            "disk_peak_bytes": max(phase["disk_bytes"] for phase in phases.values()),
            "disk_scope": "allocated_files_in_job_scratch_including_transfer_caches",
            "memory_peak_bytes": int(kernel_peak.read_text()),
            "memory_scope": "cgroup_v2_including_file_cache",
            "phases": phases,
        }

    def check_budgets(self):
        result = self.report()
        if result["disk_peak_bytes"] >= DISK_BYTES or result["memory_peak_bytes"] >= RAM_BYTES:
            raise RuntimeError(f"Presupuesto excedido: disco={result['disk_peak_bytes']:,}, "
                               f"RAM={result['memory_peak_bytes']:,} bytes")
        return result
