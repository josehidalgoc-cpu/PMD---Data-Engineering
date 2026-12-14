# AfterRain · alerta temprana post-inundación

Integración del trabajo de **José Luis (Data Engineering)** y **Justin (ML, streaming y dashboard)** sobre el historial oficial de [PMD---Data-Engineering](https://github.com/josehidalgoc-cpu/PMD---Data-Engineering). Unidad: provincia × semana epidemiológica; dengue y leptospirosis, horizontes de 2, 3 y 4 semanas.

## Arranque

Desde **WSL2 Ubuntu-24.04**, con su Docker Engine disponible:

```bash
cd /mnt/d/AfterRain
DATA_MODE=real docker compose up -d --build
```

Para una demostración con datos sintéticos explícitamente identificados:

```bash
DATA_MODE=mock docker compose up -d --build
```

No se necesita copiar `.env`, descargar fuentes, generar fixtures ni entrenar manualmente. El primer arranque extrae los PDF ya publicados, integra las fuentes, entrena y recarga los modelos, inicia streaming, reproduce dos semanas y verifica el dashboard. Puede tardar varios minutos. Los siguientes arranques reutilizan artefactos compatibles. La demostración sintética nueva usa `mock-v2`, manteniendo aparte los modelos `mock-v1` anteriores. Las dependencias de las imágenes y el conector Spark–Kafka requieren red en la primera construcción.

Abrir [AfterRain](http://localhost:8501), [HDFS](http://localhost:9870) y [Spark](http://localhost:8080). Kafka externo: `localhost:29092`. Usar el mismo Engine de Ubuntu, no el Engine separado de Docker Desktop.

El proyecto Compose se llama **alerta-integrado**, para reutilizar el clúster existente al mover el checkout. Antes de arrancar otra copia, comprobar `docker compose ls` y `docker ps`. No iniciar dos copias simultáneamente. Se conservan los volúmenes `alerta-integrado_namenode-data`, `alerta-integrado_datanode-data` y `alerta-integrado_kafka-logs-v2`. No usar `down -v`.

## Flujo y persistencia

```mermaid
flowchart LR
  R[Fuentes versionadas: MSP, CHIRPS, ERA5, SAR, población] --> B[Extracción y batch Spark]
  B --> H[HDFS: Parquet provincial semanal]
  H --> M[MLlib: Random Forest y GBT]
  H --> P[Replay Kafka: casos-reportados y clima]
  M --> S[Spark Structured Streaming]
  P --> S
  S --> K[Kafka: alertas-riesgo]
  S --> D[AfterRain: mapa, ranking y series]
```

Hadoop 3.3.6, Kafka 3.8.0 KRaft, Spark 3.5.3 / Scala 2.12 / Java 17; conector `spark-sql-kafka-0-10_2.12:3.5.3`. Los datos procesados son Parquet Snappy, particionados por `anio` y `semana_epidemiologica`.

- `/raw`: fuentes publicadas; no se vuelven a descargar. Las extracciones anteriores se preservan durante la transición.
- `/processed/_sources/<huella>`: tablas y serie MSP con control de calidad; no sobrescriben los CSV fuente.
- `/processed/historico-semanal-versiones/<huella>`: versiones del histórico; la ruta contractual `/processed/historico-semanal` expone el histórico activo. Se archiva el histórico anterior.
- `/processed/_metadata`: manifiestos, nulos, cobertura provincial/semanal y validación.
- `/models/real-a08ba63-<huellas>`: modelos y manifiesto. La huella depende de datos y código; los antiguos `real-a08ba63-v1` se conservan y no se seleccionan automáticamente.
- `outputs/`, `models/`, `.ivy2/`, checkpoints y SQLite son regenerables e ignorados por Git. Estados y checkpoints se separan por versión y modo.

## Datos y límites

El commit oficial `a08ba63` incluye 378 PDF MSP, series/tablas extraídas, CHIRPS, Open-Meteo, Sentinel-1, población y cartografía de las 24 provincias. La [auditoría de fuentes](docs/evidencias/fuentes-repositorio.json) registra hashes, cobertura, columnas y nulos. Los originales de `data/` se conservan sin modificaciones.

Open-Meteo aporta 61.488 filas diarias, sin nulos climáticos (2019-12-01–2026-12-05), muestreadas en una capital por provincia. Sentinel-1 aporta 8.688 filas semanales: 7.378 porcentajes y 1.310 nulos; solo se aceptan valores con cobertura ≥60%. **Su denominador es el área observada elegible, no el área provincial completa.** El modelo lo denomina `agua_estancada_area_elegible_pct_t`; no se declara cumplida la variable provincial exacta del enunciado. Ver la [aclaración contractual](contratos/ADENDA_FUENTES_REALES.md).

Los incrementos de casos proceden de tablas reconciliadas y gráficos calibrados de los PDF existentes. Huecos y revisiones negativas permanecen nulos. HTTP Last-Modified no se acepta como publicación: las fechas de disponibilidad desconocidas permanecen nulas. Calendario: convención domingo–sábado del módulo original, pendiente de verificación oficial completa.

La evaluación es **retrospectiva**, incluye clima/SAR contemporáneos observados hasta la semana de origen y usa una referencia poblacional 2022 constante. No demuestra operación histórica as-of; la máscara JRC de agua permanente tampoco es una versión histórica de cada origen. `as_of` excluye valores con disponibilidad desconocida o futura.

RF y GBT se comparan en 2024, entrenando con objetivos anteriores; el ganador se reajusta con objetivos hasta 2024 y se evalúa una sola vez en 2025–2026. Se purgan etiquetas que alcancen el primer origen de validación/test; imputadores ajustados dentro de cada corte. Recall es prioritario porque omitir brotes impide priorizar intervención, pero se reportan también precisión, F1, AUC y matrices de confusión. Scores y niveles son experimentales, sin calibración sanitaria.

## Pruebas y entrega

```bash
docker compose --profile tests run --build --rm tests
```

La suite de pruebas se ejecuta en una imagen aislada basada en el runtime Spark del proyecto. Los filtros, mapa, ranking y series se validan adicionalmente con Streamlit AppTest y navegador. [Auditoría final](docs/AUDITORIA_FINAL.md), [integración](docs/INFORME_INTEGRACION_FINAL.md), [demostración](docs/GUIA_DEMOSTRACION.md) y [enunciado original](docs/enunciado-original.txt).

Los informes de preintegración conservan el contexto de su fecha; sus afirmaciones sobre fuentes ausentes quedan sustituidas por esta auditoría del repositorio oficial. [README original de José Luis](docs/historico/README_Data_Engineering_a08ba63.md).
