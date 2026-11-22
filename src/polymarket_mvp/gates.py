"""Explicit feasibility gates; estimates are never completion evidence."""

from dataclasses import dataclass, asdict


@dataclass(frozen=True)
class Projection:
    """Estimación de tiempo y cobertura utilizada por el control de presupuesto anterior.

    Argumentos al crear la instancia, en orden:
        processing_seconds: Tiempo de procesar los originales, en segundos.
        census_seconds: Tiempo de construir el censo, en segundos.
        training_seconds: Tiempo de entrenar, en segundos.
        evaluation_seconds: Tiempo de evaluar, en segundos.
        elapsed_seconds: Tiempo transcurrido que se incluye en el cálculo, en segundos.
        minimum_windows: Mínimo de ventanas necesario.
        budget_windows: Máximo de ventanas que permite el presupuesto.
        full_file_benchmarks: Cantidad de ensayos realizados con archivos completos.

    Instancia: Sus campos guardan tiempos en segundos y cantidades de ventanas o archivos.
    """
    processing_seconds: float
    census_seconds: float
    training_seconds: float
    evaluation_seconds: float
    elapsed_seconds: float
    minimum_windows: int
    budget_windows: int
    full_file_benchmarks: int

    def report(self):
        """Suma tiempos y compara ventanas disponibles con el mínimo exigido. Conserva la regla anterior de 48 horas para este cálculo auxiliar.

        Argumentos, en el orden de la firma:
            self: Instancia sobre la que se realiza la operación. Python la pasa automáticamente.

        Devuelve: Diccionario con la duración calculada y los controles de presupuesto.
        """
        result = asdict(self)
        total = sum(
            (
                self.processing_seconds,
                self.census_seconds,
                self.training_seconds,
                self.evaluation_seconds,
                self.elapsed_seconds,
            )
        )
        result.update(
            projected_hours=total / 3600,
            performance_gate=self.full_file_benchmarks >= 3 and total <= 48 * 3600,
            cardinality_gate=self.minimum_windows <= self.budget_windows,
        )
        return result

    def require_full(self):
        """Devuelve la proyección si alcanza el requisito de tiempo y número de pruebas. Si no, informa qué cálculo impidió avanzar. El recorrido integral actual usa su propio control en full.py.

        Argumentos, en el orden de la firma:
            self: Instancia sobre la que se realiza la operación. Python la pasa automáticamente.

        Devuelve: El reporte si cumple el control. Lanza RuntimeError si no lo cumple.
        """
        r = self.report()
        if not r['performance_gate']:
            raise RuntimeError(f'FULL blocked pending measured alternatives: {r}')
        return r
