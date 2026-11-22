"""Crash-safe publication: immutable Parquet objects precede SQLite confirmation."""

import hashlib
import json
import os
import sqlite3
import uuid
from pathlib import Path

import pyarrow.parquet as pq


def digest(path):
    """Lee un archivo por trozos para calcular su huella SHA256 sin cargar el archivo entero.

    Argumentos, en el orden de la firma:
        path: Ruta del archivo que se va a leer o escribir.

    Devuelve: Texto hexadecimal con la huella SHA256.
    """
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(8 << 20), b''):
            h.update(block)
    return h.hexdigest()


class Manifest:
    """Registro en disco de los archivos confirmados y sus sustituciones.

    Argumentos al crear la instancia, en orden:
        root: Carpeta raíz de los archivos que administra esta operación.

    Instancia: Expone root, la carpeta del registro, y db, su conexión SQLite.
    """
    def __init__(self, root):
        """Abre el registro de avances en SQLite, una base de datos guardada en un archivo. Crea los espacios donde anota trabajos, archivos confirmados y sustituciones.

        Argumentos, en el orden de la firma:
            self: Instancia sobre la que se realiza la operación. Python la pasa automáticamente.
            root: Carpeta raíz de los archivos que administra esta operación.

        Devuelve: None. Deja preparada la instancia.
        """
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.root / 'manifest.sqlite')
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS commits(unit TEXT PRIMARY KEY, metadata TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS objects(unit TEXT, path TEXT UNIQUE, sha256 TEXT, rows INTEGER);
        CREATE TABLE IF NOT EXISTS compactions(name TEXT PRIMARY KEY, metadata TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS replacements(path TEXT PRIMARY KEY, sha256 TEXT NOT NULL, rows INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS retired(path TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS io(id INTEGER PRIMARY KEY, source TEXT, row_group INTEGER,
          operation TEXT, bytes INTEGER, seconds REAL, attempt TEXT);
        ''')

    def confirmed(self, unit):
        """Busca si la unidad de trabajo ya tiene una entrada de confirmación.

        Argumentos, en el orden de la firma:
            self: Instancia sobre la que se realiza la operación. Python la pasa automáticamente.
            unit: Identificador de una unidad de trabajo.

        Devuelve: True si la unidad ya está confirmada, False en caso contrario.
        """
        return (
            self.db.execute('SELECT 1 FROM commits WHERE unit=?', (unit,)).fetchone()
            is not None
        )

    def publish(self, unit, tables, metadata, fail_at=None):
        """Guarda cada tabla en un archivo provisional, verifica filas y huella, y publica los archivos antes de escribir una confirmación conjunta en la base de datos.

        Argumentos, en el orden de la firma:
            self: Instancia sobre la que se realiza la operación. Python la pasa automáticamente.
            unit: Identificador de una unidad de trabajo.
            tables: Tablas por nombre, listas para publicarse.
            metadata: Datos complementarios que se anotan en la confirmación.
            fail_at: Punto de fallo simulado por las pruebas, o None para guardar normalmente.

        Devuelve: True si se publicó una unidad nueva, False si ya estaba confirmada.
        """
        if self.confirmed(unit):
            return False
        objects = []
        for kind, table in tables.items():
            name = f'{uuid.uuid4().hex}_{kind}.parquet'
            path = self.root / name
            tmp = path.with_suffix('.tmp')
            from .columnar import write

            write(table, tmp)
            with open(tmp, 'rb') as f:
                os.fsync(f.fileno())
            sha = digest(tmp)
            if pq.ParquetFile(tmp).metadata.num_rows != table.num_rows:
                raise ValueError('Parquet row count mismatch')
            os.replace(tmp, path)  # Publicar antes de confirmar en el manifiesto.
            objects.append((unit, name, sha, table.num_rows))
        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        if fail_at == 'before_commit':
            raise RuntimeError('Injected crash before manifest commit')
        with self.db:
            self.db.executemany('INSERT INTO objects VALUES (?,?,?,?)', objects)
            self.db.execute(
                'INSERT INTO commits VALUES (?,?)',
                (unit, json.dumps(metadata, sort_keys=True)),
            )
        return True

    def verify(self):
        """Comprueba que existan los archivos vigentes y que sus conteos y huellas sean los registrados.

        Argumentos, en el orden de la firma:
            self: Instancia sobre la que se realiza la operación. Python la pasa automáticamente.

        Devuelve: Número de unidades confirmadas tras verificar los archivos.
        """
        for path, sha, rows in self.db.execute(
            'SELECT path,sha256,rows FROM objects WHERE path NOT IN (SELECT path FROM retired) UNION ALL SELECT path,sha256,rows FROM replacements'
        ):
            p = self.root / path
            if (
                not p.exists()
                or digest(p) != sha
                or pq.ParquetFile(p).metadata.num_rows != rows
            ):
                raise ValueError(f'Invalid committed object: {path}')
        return self.db.execute('SELECT count(*) FROM commits').fetchone()[0]

    def orphans(self):
        """Enumera archivos de tabla sin una entrada en el registro. Pueden quedar después de una interrupción anterior a la confirmación.

        Argumentos, en el orden de la firma:
            self: Instancia sobre la que se realiza la operación. Python la pasa automáticamente.

        Devuelve: Lista ordenada de nombres de archivos sin entrada de confirmación.
        """
        known = {r[0] for r in self.db.execute('SELECT path FROM objects')}
        return sorted(
            p.name for p in self.root.glob('*.parquet') if p.name not in known
        )

    def compact(self, paths, metadata, delete_originals=False):
        """Comprueba las series que reemplazan parciales y confirma la sustitución en la base de datos. Solo retira archivos anteriores cuando se pidió hacerlo y tras verificar sus reemplazos.

        Argumentos, en el orden de la firma:
            self: Instancia sobre la que se realiza la operación. Python la pasa automáticamente.
            paths: Rutas de las series que reemplazarán a los parciales.
            metadata: Datos complementarios que se anotan en la confirmación.
            delete_originals: Indica si se pueden retirar los parciales sustituidos.

        Devuelve: Cantidad de archivos de sustitución registrados.
        """
        objects = []
        for path in paths:
            p = Path(path).resolve()
            sha = digest(p)
            if sha != metadata['sha256'].get(p.name):
                raise ValueError(
                    f'Cannot retire partials: canonical checksum mismatch for {p}'
                )
            objects.append((str(p), sha, pq.ParquetFile(p).metadata.num_rows))
        if sum(rows for _, _, rows in objects) != metadata['series_rows']:
            raise ValueError('Cannot retire partials: canonical row count mismatch')
        self.verify()
        with self.db:
            self.db.executemany(
                'INSERT OR REPLACE INTO replacements VALUES (?,?,?)', objects
            )
            self.db.execute(
                'INSERT OR REPLACE INTO compactions VALUES (?,?)',
                ('final_series', json.dumps(metadata, sort_keys=True)),
            )
            self.db.execute(
                "INSERT OR IGNORE INTO retired SELECT path FROM objects WHERE path LIKE '%_features.parquet'"
            )
        self.verify()
        if delete_originals:
            for (name,) in self.db.execute('SELECT path FROM retired'):
                path = self.root / name
                if not path.resolve().is_relative_to(self.root.resolve()):
                    raise ValueError('Refusing deletion outside owned parts directory')
                path.unlink(missing_ok=True)
        return len(objects)
