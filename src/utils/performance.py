import time
from contextlib import contextmanager


@contextmanager
def time_it(label: str):
    """
    Context manager para medir o tempo de execução de blocos de código.
    Útil para identificar gargalos em chamadas de API e processamento.
    """
    start = time.perf_counter()
    yield
    end = time.perf_counter()
    print(f"  [TIMER] {label}: {end - start:.2f}s")
