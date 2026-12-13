# Fixtures SINTÉTICOS

Generados con `python -m tests.data.generar_fixture_sintetico`. **No son datos reales.**

- `processed/historico-semanal/`: Parquet Snappy particionado por `anio`/`semana_epidemiologica` (contrato §3), 24 provincias,
  2023-SE40 a 2025-SE26, con nulos (casos sin publicar, agua sin cobertura SAR, lluvia/clima incompletos), picos de brote en Guayas (09) y Manabí (13)
  y cambios de año. `*_disponible_desde` y `clima_disponible_desde` son null (no recuperables).
- `raw/cartografia/provincias.geojson`: rectángulos con IDs oficiales; sirve para probar el join por `provincia_id`.
- `kafka/*.jsonl`: eventos de 4 semanas (2024-SE51 a 2025-SE02), formato `key<TAB>json`.
- Para usarlos: `HDFS_URI=file://$PWD/contratos/fixtures/sintetico`.
