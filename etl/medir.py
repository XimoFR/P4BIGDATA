"""Ejecuta el ETL y muestra el tiempo y el pico de memoria.

Equivale a '/usr/bin/time -v python etl_urbano_pandas_s3.py', que no existe en Windows.
"""
import runpy
import sys
import time
from pathlib import Path


def pico_memoria_mb() -> float:
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        class Contadores(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD)] + [
                (nombre, ctypes.c_size_t) for nombre in (
                    "PeakWorkingSetSize", "WorkingSetSize",
                    "QuotaPeakPagedPoolUsage", "QuotaPagedPoolUsage",
                    "QuotaPeakNonPagedPoolUsage", "QuotaNonPagedPoolUsage",
                    "PagefileUsage", "PeakPagefileUsage")
            ]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        kernel32.K32GetProcessMemoryInfo.argtypes = [
            wintypes.HANDLE, ctypes.POINTER(Contadores), wintypes.DWORD]
        c = Contadores()
        c.cb = ctypes.sizeof(c)
        if not kernel32.K32GetProcessMemoryInfo(
                kernel32.GetCurrentProcess(), ctypes.byref(c), c.cb):
            raise ctypes.WinError(ctypes.get_last_error())
        return c.PeakWorkingSetSize / 1024**2

    import resource
    pico = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return pico / (1024**2 if sys.platform == "darwin" else 1024)


inicio = time.perf_counter()
runpy.run_path(str(Path(__file__).resolve().parent / "ejecutar_local.py"), run_name="__main__")
segundos = time.perf_counter() - inicio

print("\n=== Recursos ===")
print(f"  Tiempo de ejecución:  {segundos:6.2f} s")
print(f"  Memoria máxima (RSS): {pico_memoria_mb():6.0f} MB")
