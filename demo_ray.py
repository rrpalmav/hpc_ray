"""Estima pi por lotes y compara Python secuencial con Ray Core."""
import argparse
import json
import math
import os
import platform
import statistics
import sys
from pathlib import Path
from time import perf_counter

from pi_kernel import count_inside


def positive(value):
    result = int(value)
    if result < 1:
        raise argparse.ArgumentTypeError("Debe ser un entero positivo")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=positive, default=8_000_000)
    parser.add_argument("--batches", type=positive, default=16)
    parser.add_argument("--cpus", type=positive, default=min(4, os.cpu_count() or 1))
    parser.add_argument("--repeats", type=positive, default=3)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--serial-only", action="store_true")
    parser.add_argument("--address", help="Clúster existente, por ejemplo auto")
    parser.add_argument("--output", type=Path, default=Path("resultados.json"))
    args = parser.parse_args()
    if args.samples < args.batches:
        parser.error("samples debe ser mayor o igual que batches")
    q, remainder = divmod(args.samples, args.batches)
    jobs = [(q + (i < remainder), args.seed + i) for i in range(args.batches)]
    sequential_times = []
    for _ in range(args.repeats):
        start = perf_counter()
        expected = [count_inside(n, seed) for n, seed in jobs]
        sequential_times.append(perf_counter() - start)
    total_inside = sum(expected)
    report = {
        "python": sys.version.split()[0], "platform": platform.platform(),
        "samples": args.samples, "batches": args.batches, "seed": args.seed,
        "repeats": args.repeats, "pi": 4 * total_inside / args.samples,
        "absolute_error": abs(4 * total_inside / args.samples - math.pi),
        "sequential_seconds": sequential_times,
        "sequential_median_s": statistics.median(sequential_times),
    }
    if not args.serial_only:
        try:
            import ray
        except ImportError:
            parser.exit(2, "Instala las dependencias: python -m pip install -r requirements.txt\n")

        task = ray.remote(num_cpus=1, max_retries=2)(count_inside)

        @ray.remote(num_cpus=0)
        class Accumulator:
            def __init__(self):
                self.results = {}

            def add(self, batch_id, inside, samples):
                # La clave impide contar dos veces un lote si se vuelve a enviar.
                self.results[batch_id] = (inside, samples)

            def summary(self):
                hits = sum(v[0] for v in self.results.values())
                n = sum(v[1] for v in self.results.values())
                return {"batches": len(self.results), "samples": n,
                        "inside": hits, "pi": 4 * hits / n}

        start = perf_counter()
        if args.address:
            ray.init(address=args.address, log_to_driver=False)
        else:
            ray.init(num_cpus=args.cpus, include_dashboard=False, log_to_driver=False)
        report["ray_init_s"] = perf_counter() - start
        try:
            # Calentamiento explícito. No entra en el tiempo de cálculo caliente.
            start = perf_counter()
            ray.get([task.remote(1000, i) for i in range(args.cpus)])
            report["warmup_s"] = perf_counter() - start
            parallel_times = []
            for _ in range(args.repeats):
                start = perf_counter()
                refs = [task.remote(n, seed) for n, seed in jobs]
                actual = ray.get(refs)
                parallel_times.append(perf_counter() - start)
                if actual != expected:
                    raise RuntimeError("Los resultados por lote no coinciden")
            # Actor como demostración separada, fuera de la comparación de tareas.
            start = perf_counter()
            actor = Accumulator.remote()
            ray.get([actor.add.remote(i, hits, jobs[i][0])
                     for i, hits in enumerate(actual)])
            summary = ray.get(actor.summary.remote())
            if summary["inside"] != total_inside or summary["samples"] != args.samples:
                raise RuntimeError("El actor no ha agregado todos los lotes")
            report.update({
                "ray_version": ray.__version__, "cluster_resources": ray.cluster_resources(),
                "parallel_seconds": parallel_times,
                "parallel_median_s": statistics.median(parallel_times),
                "speedup_warm": report["sequential_median_s"] / statistics.median(parallel_times),
                "actor": summary, "actor_demo_s": perf_counter() - start,
                "exact_batch_match": True,
            })
        finally:
            ray.shutdown()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"\nResultado guardado en {args.output.resolve()}")


if __name__ == "__main__":
    main()
