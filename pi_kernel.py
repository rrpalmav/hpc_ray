"""Cálculo puro compartido por los modos secuencial y Ray."""
import random


def count_inside(samples: int, seed: int) -> int:
    if samples < 1:
        raise ValueError("samples debe ser positivo")
    rng = random.Random(seed)
    inside = 0
    for _ in range(samples):
        x, y = rng.random(), rng.random()
        inside += x * x + y * y <= 1.0
    return inside
