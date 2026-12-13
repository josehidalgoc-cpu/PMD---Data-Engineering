"""Genera datos SINTÉTICOS de entrada y los sube a /raw del almacén (HDFS o local). Sólo para pruebas de tubería."""
import tempfile
from datetime import date
from pathlib import Path

from ingesta.comun.almacen import Almacen
from tests.data.make_synthetic import crear_raw


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        raiz = Path(tmp)
        info = crear_raw(raiz, date(2023, 10, 1), date(2025, 6, 28))
        alm = Almacen()
        for f in sorted((raiz / "raw").rglob("*.csv")):
            alm.escribir("/" + str(f.relative_to(raiz)), f.read_bytes())
        print(f"Subidos datos SINTÉTICOS: {info['n_semanas']} semanas {info['primera']} -> {info['ultima']}")


if __name__ == "__main__":
    main()
