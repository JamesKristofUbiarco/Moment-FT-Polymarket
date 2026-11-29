# Cómo retomar el proyecto

El [README principal](../../README.md) explica cómo instalar las dependencias con uv, ejecutar el ensayo de un archivo y lanzar el recorrido completo. El [informe integral](../../INFORME_PRUEBA_INTEGRAL_MVP.md) documenta resultados, tiempos y fallos.

- `inventory_enriched.json` fija los 164 originales, su revisión y sus conteos. `coverage.json` y `mission.json` respaldan la cobertura y los tiempos de la corrida integral.
- `full_result.json` guarda el resultado de Small r=8. Las carpetas `small-r16` y `base-r16` guardan el código de lanzamiento, las diferencias del modelo con el código principal y los resultados medidos.
- Para volver a ejecutar desde cero hay que descargar los originales y el modelo preentrenado, y reconstruir las series, el censo y los paquetes. Los reportes de esta carpeta son evidencia histórica. Inicia el nuevo trabajo en una carpeta de ejecución vacía para que el programa calcule sus propios comprobantes.

## Repetir los experimentos r=16

Los parches se aplican de forma independiente, en dos copias separadas del código. Desde la raíz de cada copia puedes comprobar el parche con `git apply --check evidence/reanudacion/small-r16/modelo.patch` o la ruta equivalente de Base y luego aplicarlo con `git apply`. Prepara primero los derivados y el resultado de Small r=8 con el código sin parchear. Corre Small r=16 antes de Base r=16, ya que el script de Base lee el resultado de Small r=16 para construir su tabla final.

Coloca el script de lanzamiento de cada variante en `runs/mvp/experiment_r16/run.py` o `runs/mvp/experiment_base_r16/run.py`, según corresponda. Cada carpeta requiere un enlace `full_census` que apunte a `../full_census`. Ambos scripts leen el paquete de entrenamiento común de `runs/mvp/full_packs/train`. Ejecuta desde el entorno de la copia que tenga aplicado el parche correspondiente.

Revisiones de MOMENT usadas para estos experimentos:

- Small `411e288267f82cce86296dbe4d6c8bc533cc162f`
- Base `bf76fff1daab4a1a249efbe38952745b1c481216`
