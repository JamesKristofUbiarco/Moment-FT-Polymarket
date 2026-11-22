# Guía de lectura del código

Este documento acompaña los archivos Python originales. Lee primero el apartado del archivo y después el código que señala. Las explicaciones están separadas del texto de Python porque algunos resultados guardados identifican el código mediante una huella calculada sobre su texto exacto.

El recorrido principal pasa de originales a series, de series a ventanas y de ventanas a entrenamiento y evaluación. Una ventana es un tramo de 512 segundos de un activo. El modelo recibe observaciones anteriores y trata de reconstruir ocho valores ocultos. Compara su respuesta con los valores observados.


## [__init__.py](src/polymarket_mvp/__init__.py)

- **Versiones**. Guarda la dirección de los datos y las versiones exactas de los datos y del modelo. Una revisión es el identificador de una versión concreta. Fijarla permite repetir el trabajo aunque más adelante cambie lo publicado.

## [catalog.py](src/polymarket_mvp/catalog.py)

- **[build_catalog](src/polymarket_mvp/catalog.py#L10)**. Reúne la información de qué activo pertenece a qué condición. Un activo es una pieza negociable como YES o NO. La condición es la pregunta o resultado al que se refiere.
- **Archivos de entrada**. Consulta los registros de avances para localizar únicamente las tablas de relaciones guardadas. Calcula una huella de la lista de rutas para reconocer la misma entrada.
- **Importación y recuperación**. Abre una base de trabajo en disco y reutiliza su tabla si consta que terminó de importar las entradas. Si hace falta importarlas, abre grupos de 128 archivos para no agotar el número que el sistema permite abrir a la vez.
- **Agrupación y salida**. DuckDB, el programa que ejecuta las consultas de tablas, reúne las apariciones de cada pareja y conserva sus fechas extremas y su número de eventos. Guarda el catálogo, los activos con más de una condición y el resumen.

## [columnar.py](src/polymarket_mvp/columnar.py)

- **[options](src/polymarket_mvp/columnar.py#L15)**. Elige cómo comprimir cada columna de una tabla Parquet, un archivo que almacena los datos por columnas. Para ciertos números cercanos entre sí puede guardar sus diferencias. Para otros valores repetidos usa una lista de equivalencias. Ambos métodos conservan los valores.
- **[write](src/polymarket_mvp/columnar.py#L37)**. Escribe la tabla con las opciones calculadas según sus columnas y el nivel de compresión pedido.

## [download.py](src/polymarket_mvp/download.py)

- **[atomic_json](src/polymarket_mvp/download.py#L14)**. Escribe un reporte de texto en un archivo provisional, sincroniza su contenido, cambia su nombre al definitivo y sincroniza la carpeta. La sustitución evita que otro lector encuentre un reporte a medio escribir.
- **[inventory](src/polymarket_mvp/download.py#L38)**. Lee la lista guardada de los originales o la solicita al sitio que publica el conjunto de datos. Ordena los archivos, les asigna números y comprueba la versión, el número de archivos y el total de bytes.
- **[download](src/polymarket_mvp/download.py#L86)**. Reutiliza una descarga con el tamaño y comprobante esperados. Para originales grandes elige la descarga por trozos; para los demás lleva una sola descarga provisional.
- **Descarga de un solo archivo**. Pide a la red continuar desde la cantidad de bytes ya guardada. Registra intentos, comprueba que el servidor respondió al intervalo pedido, verifica tamaño y huella SHA256 y publica el archivo. SHA256 es una huella calculada a partir del contenido.
- **[parallel_download](src/polymarket_mvp/download.py#L187)**. Divide la parte pendiente en intervalos para descargarlos a la vez. Reúne el prefijo existente y los trozos en orden, comprueba el tamaño y la huella del conjunto, y solo entonces elimina los fragmentos.
- **[fetch](src/polymarket_mvp/download.py#L212)**. Descarga un intervalo y guarda sus avances en un archivo propio. Si una conexión se corta puede pedir solo la parte que aún falta. Respeta el plazo entre intentos.

## [engine.py](src/polymarket_mvp/engine.py)

- **[usage](src/polymarket_mvp/engine.py#L26)**. Mide la memoria del proceso, el tiempo de procesador y los bytes leídos o escritos según el sistema. El pico de un proceso no representa toda la memoria del equipo.
- **[_process](src/polymarket_mvp/engine.py#L48)**. Convierte un original en resultados parciales y un registro verificable de avance. Acepta lectura local y lectura remota de prueba.
- **Identidad y lectura**. Guarda la identidad del original y la huella del archivo que define los cálculos. Así puede rechazar una carpeta de resultados preparada con otras reglas. Comprueba columnas y tipos antes de leer los eventos.
- **[counted](src/polymarket_mvp/engine.py#L114)**. Envuelve la petición remota de un intervalo de bytes y anota su duración y tamaño para distinguir peticiones de red de grupos procesados.
- **Lotes y unidades**. Lee grupos de filas de Parquet por lotes, limita tiempo y espacio y salta las unidades ya confirmadas. En cada lote llama a las reglas de cálculo y extrae a la vez los vínculos entre activos y condiciones. Publica parciales y sus conteos antes de confirmar la unidad.
- **Reporte de lectura**. Registra el intento, suma los conteos de unidades confirmadas y declara completo el original cuando coinciden los grupos pedidos y las filas declaradas.
- **[_consolidate](src/polymarket_mvp/engine.py#L470)**. Combina los parciales para producir una fila por activo, condición y segundo. Define cómo sumar conteos, conservar extremos y escoger primer y último valor con un desempate reproducible.
- **Reparto en grupos**. Reparte por activo en carpetas de trabajo para tratar una parte cada vez. La agrupación posterior puede usar archivos temporales cuando el trabajo no cabe en memoria.
- **[flush_bucket](src/polymarket_mvp/engine.py#L561)**. Reúne las tablas pendientes de un grupo y escribe sus filas en el archivo asignado a ese grupo.
- **[write_bucket](src/polymarket_mvp/engine.py#L585)**. Acumula la parte recién repartida para un grupo. Cuando reúne suficientes filas, llama a la escritura del grupo.
- **[close_cycle](src/polymarket_mvp/engine.py#L601)**. Termina los escritores del turno para liberar sus archivos abiertos antes de continuar.
- **Unión y comprobación**. Ordena y combina las contribuciones que comparten una clave. La variante de claves repetidas evita volver a agrupar filas únicas. Comprueba la suma de eventos y registra una huella de cada salida.
- **[consolidate](src/polymarket_mvp/engine.py#L792)**. Evita que dos consolidaciones escriban a la vez en la misma carpeta y llama al cálculo de unión.
- **[process](src/polymarket_mvp/engine.py#L812)**. Evita que dos lecturas escriban a la vez en la misma carpeta y llama al procesamiento de un original.
- **[verify_series](src/polymarket_mvp/engine.py#L832)**. Comprueba que las salidas anunciadas estén presentes, que sus huellas coincidan y que la suma de filas corresponda al reporte.

## [features.py](src/polymarket_mvp/features.py)

- **Columnas y claves**. Declara las columnas esperadas del original y los campos que identifican una fila resumida. El spread es la diferencia entre el mejor precio de venta y el mejor precio de compra.
- **[snapshot](src/polymarket_mvp/features.py#L46)**. Lee los lados de una copia del libro de órdenes. Busca los mejores precios en los niveles válidos y distingue lados vacíos o datos que no se pueden interpretar.
- **[partial](src/polymarket_mvp/features.py#L89)**. Recibe un lote de eventos y devuelve estadísticas parciales, relaciones y conteos de revisión. Conserva la posición original para resolver empates cuando dos eventos tienen la misma hora.
- **Calidad y resumen**. Distingue precios válidos, límites, lados vacíos y casos no utilizables. Agrupa por activo, condición y segundo para conservar valores iniciales y finales, extremos y actividad. Guarda las relaciones encontradas en la misma lectura.
- **[merge](src/polymarket_mvp/features.py#L266)**. Une resultados parciales que corresponden al mismo grupo y aplica reglas distintas para sumas, extremos y valores de los extremos temporales.

## [full.py](src/polymarket_mvp/full.py)

- **[verify_full](src/polymarket_mvp/full.py#L18)**. Compara la lista de originales con las carpetas verificadas. Usa los registros de avance para reconciliar filas y grupos antes de declarar cobertura completa.
- **[Mission.__init__](src/polymarket_mvp/full.py#L89)**. Abre o crea el historial de intentos, separa el tiempo consumido de las pausas registrables y calcula hasta cuándo puede trabajar el nuevo intento.
- **[Mission.save](src/polymarket_mvp/full.py#L157)**. Guarda el historial con la hora más reciente en que el proceso mostró actividad.
- **[Mission.stage](src/polymarket_mvp/full.py#L170)**. Registra el inicio y el fin de una etapa. Si queda incompleta, conserva su estado para que el resultado final no se confunda con uno terminado.
- **[Mission.heartbeat](src/polymarket_mvp/full.py#L201)**. Actualiza la señal periódica de actividad mientras se procesan los originales.
- **[check_inventory](src/polymarket_mvp/full.py#L212)**. Comprueba que la lista con conteos internos corresponde a los mismos originales, revisión y tamaños que el inventario de descarga.
- **[evaluate_split](src/polymarket_mvp/full.py#L235)**. Prepara las ventanas de un periodo, calcula errores, verifica las salidas guardadas y libera su paquete temporal cuando puede reutilizar los resultados comprobados.
- **[execute](src/polymarket_mvp/full.py#L304)**. Comprueba el presupuesto, la tarjeta gráfica y las entradas. Impide que dos corridas escriban en la misma carpeta y deja un estado de fallo si una etapa no termina.
- **[run_full](src/polymarket_mvp/full.py#L376)**. Llama por orden al procesamiento, cobertura, catálogo, censo, selección, entrenamiento y evaluación. Publica el informe integral solo al completar el recorrido.
- **Presupuesto de entrenamiento**. Reserva espacio y tiempo para evaluar y calcula cuántas ventanas de entrenamiento pueden prepararse. Conserva el mínimo de cobertura exigido por las reglas de selección.
- **Validación y prueba**. Evalúa primero las fechas de validación para calcular el límite que señala un error inusual. Aplica ese mismo límite a las fechas de prueba.

## [gates.py](src/polymarket_mvp/gates.py)

- **[Projection.report](src/polymarket_mvp/gates.py#L31)**. Suma tiempos y compara ventanas disponibles con el mínimo exigido. Conserva la regla anterior de 48 horas para este cálculo auxiliar.
- **[Projection.require_full](src/polymarket_mvp/gates.py#L56)**. Devuelve la proyección si alcanza el requisito de tiempo y número de pruebas. Si no, informa qué cálculo impidió avanzar. El recorrido integral actual usa su propio control en full.py.

## [io_audit.py](src/polymarket_mvp/io_audit.py)

- **[audit](src/polymarket_mvp/io_audit.py#L9)**. Reúne informes de los experimentos para contar grupos solicitados, lecturas terminadas y bytes de red. Distingue las mediciones desconocidas y descarta copias de informes al sumar lecturas nuevas. Guarda el resultado para revisión.

## [model.py](src/polymarket_mvp/model.py)

- **[WindowDataset.__init__](src/polymarket_mvp/model.py#L29)**. Abre desde disco los valores, las marcas de observación y las posiciones objetivo. Mantiene los archivos disponibles por tramos en vez de cargar todas las ventanas en memoria.
- **[WindowDataset.__len__](src/polymarket_mvp/model.py#L50)**. Cuenta los ejemplos a partir de la lista que guarda la posición del objetivo de cada uno.
- **[WindowDataset.__getitem__](src/polymarket_mvp/model.py#L60)**. Recupera una ventana, guarda aparte los ocho valores que se deben reconstruir y tapa el objetivo y el futuro en la entrada visible. Una máscara marca dónde hay información y qué posiciones quedan a la vista del modelo.
- **[load_base](src/polymarket_mvp/model.py#L90)**. Carga la versión fijada de MOMENT Small en modo reconstrucción. Reconstruir significa estimar valores ocultos dentro de una ventana.
- **[adapter](src/polymarket_mvp/model.py#L107)**. Añade a las proyecciones de consulta y valor unas matrices pequeñas llamadas adaptadores LoRA. Su rango fija su tamaño. También deja entrenable la cabeza, que convierte los cálculos internos en una respuesta.
- **[prediction](src/polymarket_mvp/model.py#L128)**. Procesa un grupo de ventanas a la vez y extrae solo las ocho posiciones que se compararán con el objetivo. En la tarjeta gráfica usa BF16, una representación numérica que ocupa menos memoria.
- **[sync](src/polymarket_mvp/model.py#L152)**. Espera a que termine lo enviado a la tarjeta gráfica antes de medir el tiempo.
- **[checkpoint](src/polymarket_mvp/model.py#L167)**. Guarda un punto desde el cual puede continuar el entrenamiento. Incluye pesos entrenables, posición de lectura, estado de las elecciones aleatorias y estado de la regla que actualiza los pesos. Verifica el archivo por huella.
- **[train](src/polymarket_mvp/model.py#L203)**. Comprueba los archivos de entrada y entrena las partes habilitadas sobre los ejemplos seleccionados. Puede iniciar desde el modelo original o continuar desde un punto guardado compatible.
- **Preparación y recuperación**. Fija las elecciones aleatorias, prepara un orden reproducible de ejemplos y forma la identidad del entrenamiento. Si reanuda, verifica esa identidad y restaura pesos, posición y estado de actualización.
- **Pasos de ajuste**. Reúne ejemplos, calcula la diferencia cuadrática con sus objetivos y acumula las señales que indican cómo ajustar cada peso. Comprueba que sean finitas y que haya señal para LoRA, limita su magnitud, actualiza y guarda avances periódicos.
- **Cierre de entrenamiento**. Comprueba que las partes entrenables cambiaron cuando correspondía y que las congeladas conservan su estado. Publica el adaptador, el historial y el resumen de duración y cobertura.
- **[evaluate](src/polymarket_mvp/model.py#L411)**. Compara la reconstrucción de MOMENT original y LoRA con repetir el último valor visible. Escribe por ventana el error absoluto y cuadrático y reúne resultados por activo y condición.
- **Selección de episodios**. Calcula en validación un límite a partir de los errores más altos si no se recibió uno. Conserva los casos que lo alcanzan y agrupa candidatos por condición y bloque temporal.
- **[verify_adapter](src/polymarket_mvp/model.py#L560)**. Recarga el adaptador guardado y compara cada valor entrenado con su punto de recuperación. Registra si coinciden y la huella del punto comprobado.

## [parallel.py](src/polymarket_mvp/parallel.py)

- **[run_partitions](src/polymarket_mvp/parallel.py#L13)**. Organiza varios originales sin dejar que todos pidan disco y memoria al mismo tiempo. Cada original termina con un resumen o un error registrado.
- **[reserve](src/polymarket_mvp/parallel.py#L58)**. Comprueba que queda el recurso solicitado, espera si hace falta y libera la reserva al salir del bloque que lo usa.
- **[run_child](src/polymarket_mvp/parallel.py#L94)**. Lanza otro proceso de Python para leer o consolidar. Guarda su salida en un archivo de registro y comprueba cómo terminó.
- **[run_one](src/polymarket_mvp/parallel.py#L121)**. Busca un resultado compatible de un archivo, o reserva recursos para descargarlo, leerlo y consolidarlo. Retira los temporales cuando están confirmados sus sustitutos.
- **Resumen del grupo de trabajos**. Recoge resultados a medida que terminan, publica el estado y distingue el tiempo de calendario de la suma de tiempos de trabajos simultáneos.

## [reporting.py](src/polymarket_mvp/reporting.py)

- **[progress](src/polymarket_mvp/reporting.py#L9)**. Lee los estados escritos para los experimentos y comprueba si el proceso aún existe. Así distingue un mensaje antiguo de un trabajo activo.
- **[audit_benchmark](src/polymarket_mvp/reporting.py#L44)**. Reúne los informes de los cuatro archivos de referencia y sus tiempos de lectura, transformación, unión y escritura. Valida que los totales coincidan con el informe del grupo.
- **[projection](src/polymarket_mvp/reporting.py#L148)**. Estima tiempo, disco y cantidad de ventanas con los datos de las pruebas observadas. Comprueba el presupuesto disponible y guarda sus supuestos. Una proyección es una estimación, no una constancia de ejecución.

## [runner.py](src/polymarket_mvp/runner.py)

- **[main](src/polymarket_mvp/runner.py#L12)**. Interpreta las opciones de terminal, elige un día del inventario y hace la lectura y consolidación de ese original. Si hay una salida comprobada la reutiliza. Guarda un resumen o un fallo para poder revisar la prueba.

## [storage.py](src/polymarket_mvp/storage.py)

- **[digest](src/polymarket_mvp/storage.py#L13)**. Lee un archivo por trozos para calcular su huella SHA256 sin cargar el archivo entero.
- **[Manifest.__init__](src/polymarket_mvp/storage.py#L29)**. Abre el registro de avances en SQLite, una base de datos guardada en un archivo. Crea los espacios donde anota trabajos, archivos confirmados y sustituciones.
- **[Manifest.confirmed](src/polymarket_mvp/storage.py#L60)**. Busca si la unidad de trabajo ya tiene una entrada de confirmación.
- **[Manifest.publish](src/polymarket_mvp/storage.py#L74)**. Guarda cada tabla en un archivo provisional, verifica filas y huella, y publica los archivos antes de escribir una confirmación conjunta en la base de datos.
- **[Manifest.verify](src/polymarket_mvp/storage.py#L118)**. Comprueba que existan los archivos vigentes y que sus conteos y huellas sean los registrados.
- **[Manifest.orphans](src/polymarket_mvp/storage.py#L138)**. Enumera archivos de tabla sin una entrada en el registro. Pueden quedar después de una interrupción anterior a la confirmación.
- **[Manifest.compact](src/polymarket_mvp/storage.py#L151)**. Comprueba las series que reemplazan parciales y confirma la sustitución en la base de datos. Solo retira archivos anteriores cuando se pidió hacerlo y tras verificar sus reemplazos.

## [windows.py](src/polymarket_mvp/windows.py)

- **[build_census, versión anterior](src/polymarket_mvp/windows.py#L21)**. Conserva la primera forma de agrupar observaciones y contar bloques aptos. Queda disponible con el nombre build_census_legacy para comparaciones.
- **[select_training](src/polymarket_mvp/windows.py#L202)**. Clasifica las ventanas aptas por fecha, condición, fuente y actividad. Calcula el mínimo de representación por activo y grupo. Si quedan plazas, elige más ejemplos mediante un orden reproducible y guarda la selección.
- **[pack_windows](src/polymarket_mvp/windows.py#L312)**. Comprueba el espacio, ordena las referencias por ubicación y lee cada grupo de Parquet cuando le toca. Prepara archivos numéricos con valores, marcas de presencia y posiciones del objetivo. Guarda las huellas antes de confirmar el paquete.
- **[repartition_census](src/polymarket_mvp/windows.py#L450)**. Aplica otros cortes de fechas a un índice de ventanas existente sin repetir la lectura de las series. Vuelve a contar exclusiones y ejemplos aptos.
- **[build_census, versión activa](src/polymarket_mvp/windows.py#L509)**. Lee las series verificadas y enumera bloques observados de 512 segundos. Ordena la lectura por las fechas internas de los archivos para terminar días cuando ya no pueden aparecer observaciones anteriores.
- **Reglas de aptitud**. Separa las fechas de entrenamiento, validación y prueba. Exige dos grupos completos de ocho observaciones y usa el último como objetivo. Anota el motivo cuando un bloque se excluye.
- **[finalize](src/polymarket_mvp/windows.py#L625)**. Reúne los trozos de un día, aplica las reglas a cada conjunto de activos, guarda los valores de ventanas aptas y añade al índice sus ubicaciones y las exclusiones. Retira el trabajo provisional de ese día.
- **Índice final**. Cierra el archivo de índices y registra la cantidad de ventanas por conjunto. Un índice es una tabla que indica en qué archivo y fila buscar los datos de cada ventana.

## [worker.py](src/polymarket_mvp/worker.py)

- **Entrada desde terminal**. Lee si debe extraer información o reunir parciales, junto con sus rutas y opciones. Llama a la operación correspondiente del motor y escribe el resultado en la carpeta asignada.

## [inventory_footers.py](herramientas/inventory_footers.py)

- **[one](herramientas/inventory_footers.py#L11)**. Abre el final de un original remoto donde Parquet guarda sus conteos y descripción. Anota las filas y fechas extremas de cada grupo y mide bytes solicitados.
- **[fetch](herramientas/inventory_footers.py#L17)**. Mide cada petición de un tramo del archivo, anota cuántos bytes llegaron y devuelve esos bytes al lector.
- **Conjunto completo**. Repite la consulta para cada original y reúne sus conteos en un inventario. Leer estos datos internos todavía no procesa los eventos.

## [certify_daily_partitioning.py](herramientas/certify_daily_partitioning.py)

- **Comprobación de fechas**. Lee las fechas extremas de cada grupo y verifica si todas quedan dentro del día anunciado. Guarda la lista de excepciones y la huella del inventario al que corresponde la comprobación.

## [preflight_full.py](herramientas/preflight_full.py)

- **[main](herramientas/preflight_full.py#L14)**. Prueba el recorrido con un original entero y cortes de fechas dentro de ese día. Descarga, comprueba su huella y genera series, ventanas y las tres entradas de entrenamiento, validación y prueba.
- **Entrenamiento y recuperación**. Inspecciona las máscaras, completa un primer tramo de entrenamiento y continúa desde el punto guardado. Recarga el adaptador y evalúa con el límite calculado en validación.

## [test_engine.py](tests/mvp/test_engine.py)

- **[test_streamed_groups_consolidation_and_retry](tests/mvp/test_engine.py#L9)**. Construye un original pequeño con datos de ejemplo, lo procesa por grupos y comprueba que la consolidación y los conteos estén de acuerdo.

## [test_features.py](tests/mvp/test_features.py)

- **[test_batch_invariance_with_unordered_edges_and_invalid_close](tests/mvp/test_features.py#L8)**. Comprueba que separar los eventos en lotes no cambie los resultados cuando llegan fuera de orden y el último precio no es válido.

## [test_storage.py](tests/mvp/test_storage.py)

- **[test_crash_retry_and_corruption](tests/mvp/test_storage.py#L7)**. Provoca un fallo antes de anotar una confirmación, vuelve a publicar y comprueba que una alteración del archivo se detecte.
- **[test_verified_replacement_precedes_retirement](tests/mvp/test_storage.py#L38)**. Comprueba que el registro solo retire los archivos parciales después de verificar las series que los sustituyen.

## [test_windows.py](tests/mvp/test_windows.py)

- **[test_full_census_strict_splits_minimum_and_masks](tests/mvp/test_windows.py#L11)**. Crea series con fechas conocidas y comprueba la asignación temporal, el mínimo de cobertura y el ocultamiento del objetivo.
