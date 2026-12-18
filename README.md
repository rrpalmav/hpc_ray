# Proyecto docente: Monte Carlo con Ray Core

Estima π y compara ejecución secuencial con tareas Ray. Un actor agrega después los conteos y mantiene estado entre llamadas. No requiere datos externos ni GPU.

## Puesta en marcha

Usar Python 3.12 de 64 bits. Proyecto comprobado con Python 3.12.16 y Ray 2.61.0 en Windows. Ray en Windows figura como beta en su documentación oficial.

En PowerShell, desde esta carpeta:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe demo_ray.py --samples 8000000 --batches 16 --cpus 4 --repeats 3
```

No hace falta activar el entorno. En Linux/macOS, sustituir el ejecutable por `.venv/bin/python`. Instalar y ensayar antes de exponer. La ejecución funciona sin Internet después de instalar dependencias.

## Qué muestra

- `pi_kernel.py`: función pura, generador aleatorio local y semilla por lote.
- `demo_ray.py`: misma función en secuencial y como tarea con `ray.remote`, envío de referencias y recogida con `ray.get`.
- `Accumulator`: actor síncrono que conserva conteos por identificador de lote. Reenviar una clave reemplaza el lote en vez de duplicarlo. El estado vive en memoria y no sobrevive automáticamente a la pérdida del actor.
- `resultados.json`: tiempos, error frente a `math.pi`, recursos y verificación exacta por lote.
- `resultados_ensayo.json`: resultado real conservado para apoyar la demostración.
- `guion_15_min.md`: cronograma y explicación oral para las 12 diapositivas.

La implementación es propia y utiliza el método estándar de Monte Carlo. El tutorial oficial también utiliza la estimación de π como ejemplo de tareas y actores.

## Método y medición

Generar puntos uniformes en [0,1)². La fracción que satisface x²+y² ≤ 1 aproxima π/4. Cada lote tiene una semilla diferente. Ambos modos ejecutan los mismos lotes, incluso cuando el número de muestras no es divisible por el de lotes.

Se repite cada modo y se comparan las medianas. `speedup_warm = sequential_median_s / parallel_median_s`. Un valor inferior a 1 indica que Ray tarda más. Se excluyen del tiempo de tareas la inicialización, el calentamiento y la demostración del actor. Sus tiempos aparecen por separado. La prueba calienta tareas, pero no garantiza controlar todas las variaciones del sistema.

Resultados reales de un ensayo local, 16/12/2026, 8.000.000 muestras, 16 lotes, 4 CPU lógicas y 3 repeticiones:

| Medida | Resultado |
|---|---:|
| π estimado | 3,1411615 |
| Error absoluto | 0,00043115 |
| Mediana secuencial | 1,2700 s |
| Mediana de tareas Ray, caliente | 0,3720 s |
| Aceleración del cálculo caliente | 3,41× |
| Inicialización Ray | 6,8002 s |
| Calentamiento | 0,0330 s |
| Demostración del actor | 1,5874 s |
| Coincidencia exacta de lotes | Sí |

Estos datos describen este equipo y ensayo. El arranque supera el ahorro de una única ejecución de este tamaño. El recurso GPU detectado no se utiliza. El ejemplo usa varios procesos en una máquina, sin validar un clúster de varios nodos.

## Experimentos

Mantener `--samples` constante y cambiar `--batches` (4, 16, 256) para estudiar el coste de tareas pequeñas. Cambiar `--cpus` (1, 2, 4) y guardar cada resultado con `--output nombre.json`. Ajustar las muestras si el equipo tarda demasiado.

Comprobación rápida:

```powershell
.\.venv\Scripts\python.exe demo_ray.py --samples 10003 --batches 7 --cpus 2 --repeats 1 --output resultados_prueba.json
```

Solo secuencial, sin instalar Ray:

```powershell
python demo_ray.py --serial-only --samples 100000 --repeats 1
```

Clúster existente (opcional, no comprobado en este proyecto): instalar el mismo Ray y código en sus nodos y usar `--address auto`. Los recursos del clúster determinan la concurrencia. `--cpus` solo configura el clúster local y el número de tareas de calentamiento. No es necesario para la exposición.

## Bibliografía

Ray Team. (s. f.). Documentación consultada el 16 de diciembre de 2026:

1. [Overview](https://docs.ray.io/en/latest/ray-overview/index.html).
2. [What’s Ray Core?](https://docs.ray.io/en/latest/core/index.html).
3. [Installing Ray](https://docs.ray.io/en/latest/ray-overview/installation.html).
4. [Task fault tolerance](https://docs.ray.io/en/latest/core/fault-tolerance/tasks.html).
5. [Anti-pattern: Over-parallelizing with too fine-grained tasks harms speedup](https://docs.ray.io/en/latest/core/patterns/too-fine-grained-tasks.html).

Las URL `latest` pueden cambiar. El proyecto fija Ray 2.61.0 para su ensayo reproducible.
