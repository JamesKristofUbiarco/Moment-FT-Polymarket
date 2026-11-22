"""Lossless Parquet encoding for monotone temporal and provenance integers."""

import pyarrow as pa
import pyarrow.parquet as pq

DELTA = {
    'second',
    'event_ts_ms_first',
    'event_ts_ms_last',
    'row_position_first',
    'row_position_last',
}


def options(schema, level=3):
    """Elige cómo comprimir cada columna de una tabla Parquet, un archivo que almacena los datos por columnas. Para ciertos números cercanos entre sí puede guardar sus diferencias. Para otros valores repetidos usa una lista de equivalencias. Ambos métodos conservan los valores.

    Argumentos, en el orden de la firma:
        schema: Descripción de los nombres y tipos de las columnas.
        level: Nivel de compresión Zstandard.

    Devuelve: Diccionario de opciones para el escritor de Parquet.
    """
    delta = {
        f.name: 'DELTA_BINARY_PACKED'
        for f in schema
        if f.name in DELTA and pa.types.is_integer(f.type)
    }
    return dict(
        compression='zstd',
        compression_level=level,
        use_dictionary=[f.name for f in schema if f.name not in delta],
        column_encoding=delta,
    )


def write(table, path, level=3):
    """Escribe la tabla con las opciones calculadas según sus columnas y el nivel de compresión pedido.

    Argumentos, en el orden de la firma:
        table: Tabla de datos que se guardará.
        path: Ruta del archivo que se va a leer o escribir.
        level: Nivel de compresión Zstandard.

    Devuelve: None. El resultado queda guardado o se aplica como efecto de la operación.
    """
    pq.write_table(table, path, **options(table.schema, level))
