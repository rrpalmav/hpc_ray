# Guion de exposición: Ray, 15 minutos

Los intervalos suman 15:00 e incluyen una demo de 3 minutos. Son objetivos de ensayo: ajustar el ritmo con cronómetro. Preparar el entorno y abrir el código y el JSON antes de empezar. Las preguntas del público requieren tiempo adicional.

| Diapositiva | Intervalo | Duración |
|---|---|---:|
| 1. Portada | 0:00–0:30 | 0:30 |
| 2. Problema | 0:30–1:30 | 1:00 |
| 3. Capas | 1:30–2:30 | 1:00 |
| 4. Conceptos | 2:30–4:00 | 1:30 |
| 5. Código | 4:00–5:15 | 1:15 |
| 6. Ejecución | 5:15–6:30 | 1:15 |
| 7. Características | 6:30–7:30 | 1:00 |
| 8. Ecosistema | 7:30–8:30 | 1:00 |
| 9. Proyecto | 8:30–9:30 | 1:00 |
| 10. Demostración | 9:30–12:30 | 3:00 |
| 11. Límites y conclusión | 12:30–14:00 | 1:30 |
| 12. Bibliografía y cierre | 14:00–15:00 | 1:00 |

## 1. Portada

«¿Qué hacemos cuando nuestro programa Python tarda demasiado y tenemos varios núcleos o máquinas disponibles? Hoy presentaré Ray, un framework para expresar trabajo distribuido. Veremos sus conceptos principales y un proyecto que reparte una simulación entre varios procesos. Al final podremos explicar qué aporta Ray y cuándo compensa utilizarlo».

## 2. ¿Qué problema resuelve Ray?

«Imaginemos que debemos repetir una simulación muchas veces. Si ejecutamos cada repetición de forma secuencial, el tiempo total suma el de todas ellas. Cuando las repeticiones son independientes, distintos trabajadores pueden procesarlas a la vez. Aun así, alguien debe repartir el trabajo, gestionar resultados y resolver dependencias. Ray ofrece herramientas para esa coordinación desde Python».

Señalar las dos columnas. Explicar que varios procesos pueden trabajar en un equipo y que un clúster añade varias máquinas. Preguntar brevemente qué cálculos repetitivos conocen. Introducir el coste de enviar trabajo: repartir una operación diminuta puede resultar más caro que calcularla directamente.

## 3. Ray y sus capas

«Ray es un proyecto de código abierto cuyo sitio es ray.io. Su núcleo, Ray Core, permite construir aplicaciones distribuidas generales. Encima encontramos bibliotecas especializadas en IA. Debajo necesitamos recursos: un equipo local o un clúster con un nodo principal y nodos de trabajo. Podemos comenzar localmente, pero pasar a varias máquinas exige preparar dependencias, recursos y configuración».

Relacionar las capas con un ejemplo: aplicación de simulación, API Core y procesos de trabajo. Aclarar que la demostración utiliza Core y CPU, sin necesidad de un modelo de IA ni de servicios de pago.

## 4. Tres conceptos de Ray Core

«Una tarea representa una función que Ray puede ejecutar en un trabajador. Es adecuada para calcular un lote independiente. Un actor representa una instancia de una clase remota y mantiene estado entre llamadas. Por ejemplo, puede conservar un contador o un modelo cargado. Una ObjectRef representa un resultado remoto. Podemos esperar su valor con ray.get o utilizar la referencia como entrada de otra tarea».

Dedicar unos 25 segundos a cada concepto. Explicar que la llamada remota permite al programa continuar mientras se calcula el resultado. Una referencia no significa que el resultado ya esté disponible. Añadir que ray.put publica explícitamente un objeto, aunque el proyecto no lo necesita. En el actor síncrono de la demo, los métodos se ejecutan secuencialmente. Conectar los conceptos con lote, resultado y acumulador.

## 5. De una función a tareas paralelas

«El decorador @ray.remote convierte esta función en una tarea remota. La llamada usa .remote y devuelve una referencia. La lista envía las cuatro tareas antes de esperar. ray.get recoge sus resultados. Si esperamos inmediatamente dentro de cada vuelta, podemos impedir el paralelismo que buscábamos».

Recorrer el código con el cursor. Dar tiempo para leer la lista de referencias. Aclarar que elevar cuatro números al cuadrado es un ejemplo de sintaxis y una carga demasiado pequeña para justificar distribución. Ray decidirá cuándo ejecutar las tareas según sus dependencias y recursos disponibles. En nuestro proyecto cada tarea hará cientos de miles de iteraciones para amortizar el envío.

## 6. Cómo se ejecuta una aplicación

«El driver es nuestro programa principal. Envía tareas y obtiene referencias. Ray las asigna a procesos de trabajo. Los resultados se administran mediante su almacén de objetos y pueden alimentar otros cálculos. En un clúster, el nodo principal coordina los servicios del sistema y los nodos aportan recursos».

Seguir verbalmente un lote: envío, worker, resultado y recogida. Explicar que solicitar una CPU es una declaración lógica para el planificador. La ejecución local de hoy usa varios procesos en una sola máquina. El proyecto incluye una opción para conectarse a un clúster existente, pero ese despliegue no forma parte del ensayo realizado.

## 7. Características que importan

«Ray permite declarar recursos, expresar dependencias y configurar recuperación ante ciertos fallos. También ofrece herramientas de observación, como logs y un Dashboard opcional. Si configuramos un autoscaler, el clúster puede ajustar su capacidad a las solicitudes de recursos».

Explicar dos límites concretos: solicitar GPU no transforma una función CPU en código GPU, y reintentar una operación con efectos externos puede repetir esos efectos. Nuestro kernel es puro y devuelve un conteo. El actor es una demostración de estado en memoria. Si necesitáramos conservarlo tras un fallo, diseñaríamos persistencia y recuperación.

## 8. Bibliotecas del ecosistema

«Data se ocupa de procesamiento de datos. Train ayuda con entrenamiento distribuido. Tune permite explorar configuraciones o hiperparámetros. RLlib trabaja con aprendizaje por refuerzo y Serve con el despliegue de modelos e inferencia. Core sirve como base para construir aplicaciones a medida».

Relacionar cada nombre con una fase de un proyecto de IA. Evitar entrar en sus API. Terminar diciendo que no necesitamos instalar todas estas bibliotecas para repartir una simulación: el proyecto usa el paquete mínimo de Ray.

## 9. Proyecto: estimar π

«Generamos puntos dentro de un cuadrado de lado uno. Contamos cuántos caen en el cuarto de círculo de radio uno. Su área es π/4, así que multiplicar la proporción por cuatro permite estimar π. Podemos dividir las muestras en lotes independientes y sumar los conteos».

Dibujar con el cursor un cuadrado y un cuarto de círculo imaginarios. Explicar que cada lote usa una semilla propia y que ambos modos reciben exactamente los mismos lotes. La coincidencia exacta comprueba nuestra implementación. La aproximación a π depende del muestreo y no tiene por qué mejorar en cada ejecución al cambiar la semilla.

## 10. Demostración, minuto a minuto

**9:30–10:30.** Abrir `pi_kernel.py` y señalar el bucle y el generador local. Abrir `demo_ray.py`. Mostrar `ray.remote(num_cpus=1, max_retries=2)(count_inside)`, la lista de llamadas `.remote` y `ray.get(refs)`. Después señalar la clase `Accumulator`, su diccionario y la llamada a `summary`. Explicar que el actor agrega después del cálculo y se mide aparte.

**10:30–11:30.** Ejecutar desde PowerShell:

```powershell
.\.venv\Scripts\python.exe demo_ray.py --samples 8000000 --batches 16 --cpus 4 --repeats 3
```

Mientras se inicia Ray, explicar que los 16 lotes se reparten entre los recursos disponibles. Abrir `resultados.json` al terminar. Revisar `exact_batch_match`, `actor.samples` y `pi`. Si el equipo tarda más de lo ensayado, abrir `resultados_ensayo.json` e identificarlo como ensayo previo, sin presentarlo como ejecución en directo.

**11:30–12:30.** Comparar `sequential_median_s` y `parallel_median_s`. «En el ensayo conservado obtuvimos 1,27 segundos frente a 0,37, una aceleración de 3,41 veces para el cálculo caliente. Inicializar Ray añadió 6,80 segundos. Por tanto, este ahorro de cálculo no compensa el arranque para una única ejecución pequeña. Reutilizar procesos y ejecutar trabajos mayores cambia la comparación». Explicar que las cifras dependen del equipo y que el proyecto conserva tres tiempos de cada modo, además de su mediana.

## 11. Cuándo conviene usar Ray

«Ray encaja cuando tenemos trabajo independiente, suficiente cálculo por tarea y recursos disponibles. En tareas pequeñas, la coordinación puede dominar. También debemos considerar la memoria y las transferencias de datos. La forma de decidir es medir una carga representativa».

Proponer dos experimentos: variar el número de lotes manteniendo las muestras y comparar una, dos y cuatro CPU. Explicar que más lotes permiten repartir mejor trabajo desigual, pero demasiados añaden coste. Mencionar que la parte secuencial y la comunicación limitan el escalado. Repetir la conclusión apoyándose en el ensayo: la igualdad de resultados está comprobada, el beneficio de tiempo exige definir qué costes se incluyen. Invitar al público a pensar en un trabajo propio que pueda dividirse en lotes.

## 12. Bibliografía y cierre

«He utilizado documentación oficial del equipo de Ray. Overview explica la estructura y las bibliotecas. El tutorial de Core documenta tareas, actores y referencias. La guía de instalación recoge requisitos y plataformas. Las páginas de tolerancia a fallos y granularidad explican las precauciones que hemos comentado».

Señalar los enlaces de las notas y el README. Aclarar que la documentación latest evoluciona y que el proyecto fija la versión utilizada en el ensayo. Cerrar al llegar a 15:00: «Ahora podemos reconocer los componentes de una aplicación Ray, ejecutar un ejemplo y evaluar sus resultados con una comparación reproducible».
