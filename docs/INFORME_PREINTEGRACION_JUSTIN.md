# Informe de preintegración — módulo de Justin

Fecha de corte: 11 de diciembre de 2026 (America/Bogota). Repositorio inspeccionado en `D:\sistema-alerta-brotes-justin`, rama `feature/ml-dashboard`. No se hizo commit ni push. Se detuvo el trabajo al cierre de fase 6; fase 7 no se ejecutó ni parcialmente.

## 1. Resumen ejecutivo

Las fases 0, 1 y 2 quedan verificadas en el entorno local, con **19/19 pruebas unitarias** al final. Se implementaron entrenamiento y evaluación temporal, inferencia batch, un adaptador de eventos con SQLite/Structured Streaming, y una UI Streamlit. La fase 3 produjo métricas de RF/GBT con fixtures sintéticos, pero Spark no pudo guardar los `PipelineModel` por la falta de Hadoop nativo en Windows. La fase 4 emite alertas válidas con `modelo_no_disponible`; no existen scores inferidos. El intento de Spark Structured Streaming con archivos mock se detuvo al enumerar el directorio por `NativeIO$Windows.access0`; no hubo Kafka ni publicación real. La interfaz pasó AppTest, pero el fixture no tiene geometrías, así que el mapa lo declara ausente. **Las fases 3–6 son parciales y no superan sus criterios de aceptación completos.**

Las métricas abajo describen exclusivamente datos inventados de software; no miden riesgo epidemiológico ni capacidad de alerta real.

## 2. Estado de cumplimiento de fases 0 a 6

| Fase | Estado | Criterio/evidencia y pendiente |
|---|---|---|
| 0 — entorno/arquitectura | Completa en local | Spark smoke previo: `sum(1..3)=6`; versiones locales no acordadas con José Luis. |
| 1 — contratos/fixtures | Completa para fixture local | Histórico mock 8.640 filas/24 provincias, validación y cinco pruebas fixture. No equivale a datos/fuentes reales. |
| 2 — features/canal/etiquetas | Completa | Nueve pruebas temporales, incluida disponibilidad de etiqueta; canal, rezagos y semanas según calendario explícito; no fuga de futuro en features. Calendario no oficial. |
| 3 — entrenamiento/evaluación | Parcial | 12 candidatos, validación 2024, test temporal 2025–2026, manifiesto y métricas generados; falla persistencia `PipelineModel` y no se pudo probar recarga. |
| 4 — inferencia batch | Parcial | Smoke produjo 144 registros contractuales (24 × 2 × 3), todos sin score por falta de `PipelineModel`. No hay predicción utilizable. |
| 5 — Structured Streaming/Kafka | Parcial | Estado durable SQLite y cinco pruebas unitarias de pairing/revisiones/rechazos. La consulta de archivos falló por runtime Windows; connector/broker y sink Kafka no están disponibles ni probados. |
| 6 — dashboard | Parcial | Streamlit AppTest: 0 excepciones con fixtures; filtros, ranking, timeline y estado visible. Mapa real no está verificable porque fixture GeoJSON tiene `geometry: null`; Docker no se probó. |

## 3. Arquitectura realmente implementada

- `ml/riesgo_justin`: esquema, lectura y validación, features/labels Spark SQL, canal endémico, entrenamiento MLlib y constructor de alertas batch.
- `streaming`: job Spark Structured Streaming con entrada Kafka o JSONL mock y `foreachBatch`; `EventStore` SQLite guarda ids/eventos, última revisión por clave, rechazos y tabla outbox. El job actualmente materializa snapshots emparejados y rechazos; **no conecta todavía el motor de inferencia ni publica alertas Kafka**. SQLite es un adaptador local de un único proceso, no almacenamiento cluster.
- `dashboard`: app Streamlit que lee alertas JSONL, Parquet local con PyArrow y GeoJSON. El dashboard no guarda su estado en la sesión y muestra errores/fuente/modo; no consume Kafka directo.
- No se editó Compose, ingesta, normalización de José Luis ni el contrato compartido.

## 4. Tecnologías, dependencias y versiones utilizadas

- Python 3.14.3; Java/JDK 25.0.1; Spark y PySpark 4.3.0 desde `D:\spark-4.3.0-bin-hadoop3`.
- PyArrow 25.0.1; pandas 3.0.3; Streamlit 1.68.0; Plotly 7.2.0. Streamlit/Plotly/pandas son opcionales para dashboard. PySpark advierte que su soporte para pandas 3.x aún puede ser incompleto; dashboard usa pandas fuera del ajuste de modelos.
- Declaración del proyecto: `pyspark==4.3.0`, `pyarrow>=19`; extras `dashboard = streamlit, plotly, pandas`, `test = pytest`. No hay lockfile; las extras de dashboard no están fijadas a versiones.
- Kafka connector Spark SQL: ausente. Kafka broker y Docker daemon: no disponibles. JDK completo requerido; Hadoop nativo de Windows no está disponible.

## 5. Archivos y módulos implementados

- Modificados/completados en ML: `ml/riesgo_justin/features.py`, `spark.py`, `training.py`, `inference.py`; `pyproject.toml`, `.gitignore`, `README.md`.
- Streaming: `streaming/job.py`, `streaming/state.py`, `streaming/__init__.py`; fixture de sobre en `contratos/fixtures/stream-events-mock/events.jsonl`.
- Dashboard: `dashboard/app.py`, `dashboard/data.py`, `dashboard/Dockerfile`, `dashboard/__init__.py`.
- Pruebas: `tests/ml/test_temporal_features.py` (incluida nueva prueba de disponibilidad de etiquetas), `tests/streaming/test_event_state.py`, `tests/dashboard/test_dashboard_data.py` y paquetes `__init__.py`.
- Documentación: `docs/estado-justin.md`, este informe. `models/mock-v1/manifest.json` y alertas batch son artefactos locales ignorados por Git.

## 6. Decisiones técnicas y justificación

1. Los rezagos se resuelven por índice de calendario de siete días; semanas 53 y cambios de año no dependen de sumar al número de semana. Los huecos no se convierten en rezagos falsos.
2. El canal usa `avg + 2 * stddev_samp`, requiere dos años observados previos y para objetivo 2025+ congela historia en 2020–2024. Igualdad al canal es etiqueta 0; desconocido sigue null.
3. La disponibilidad as-of de features y de etiquetas se conserva separada. Los fixtures históricos tienen timestamps de disponibilidad nulos; por eso el smoke entrenado fue `retrospectivo`, y no demuestra modo operativo as-of.
4. La imputación mediana se ajusta dentro de Pipeline por corte. Las cuatro variables climáticas completamente nulas en train mock se excluyen del ajuste y quedan registradas; no se sustituyen por cero.
5. Validación para selección: etiqueta objetivo 2024, entrenamiento con etiqueta objetivo hasta 2023. Selección prioriza recall con precisión ≥0.20 y tasa de positivos predichos <0.95; si ningún candidato cumple, fallback determinista por recall/F1/AUC. Test 2025–2026 no selecciona.
6. Los cortes 0.30/0.70 permanecen provisionales; los scores no se calibraron. La inferencia requiere calendario para calcular objetivo y omite horizontes cuyo calendario futuro no esté presente.
7. SQLite, biblioteca estándar, se escogió como estado durable de desarrollo sin desplegar otro servicio. No constituye estado compartido en producción y no ofrece exactly-once extremo a extremo.
8. No se crean polígonos ficticios; la falta de geometría queda como estado visible.

## 7. Contratos de entrada y salida implementados

- Histórico: esquema `HISTORICAL_SCHEMA` (17 campos); conserva `0` y `null`, particiones y validación de claves. En Windows lee Parquet vía PyArrow y JSON temporal con schema Spark tras detectar el error de Hadoop conocido; el clúster debe probar lectura Spark nativa.
- Calendario: entrada explícita JSON con lista `weeks`, marcada `mock`; valida claves y continuidad diaria de siete días. No se considera calendario MSP.
- Features: 17 columnas enumeradas en `FEATURE_COLUMNS`; casos futuros no pertenecen a la salida de features. Labels independientes `y_{dengue|leptospirosis}_h{2|3|4}` y timestamp separado `disponible_desde_*`.
- Eventos: campos `schema_version=1`, `event_id` determinista `topic|provincia|año|semana|revision`, `revision`, clave provincial/semana y campos completos de casos o clima. El parser SQLite rechaza faltantes/schema/key incorrectos, deduplica, ignora revisiones viejas y registra conflicto de mismo `event_id`.
- Alertas: JSONL respeta los 23 campos de `ALERT_SCHEMA`, id lógico de contrato, fechas resueltas por calendario y estados `datos_insuficientes`/`modelo_no_disponible` con score/nivel null. Revisiones de entrada históricas se fijan en 1 porque el histórico no trae ese metadato; streaming aún no asigna revisiones de alerta.

## 8. Comandos exactos para ejecutar independientemente

PowerShell, desde la raíz `D:\sistema-alerta-brotes-justin`:

```powershell
$env:JAVA_HOME='C:\Program Files\Java\jdk-25'
$env:SPARK_HOME='D:\spark-4.3.0-bin-hadoop3'
$env:PYTHONPATH="$env:SPARK_HOME\python\lib\pyspark.zip;$env:SPARK_HOME\python\lib\py4j-0.10.9.9-src.zip"
$env:SPARK_MASTER='local[2]'
$env:SPARK_SHUFFLE_PARTITIONS='4'
python -m ml.riesgo_justin
python -m ml.riesgo_justin.fixtures
python -m ml.riesgo_justin.training --historical contratos\fixtures\historico-semanal --calendar contratos\fixtures\calendario-mock.json --output models --mode retrospectivo
python -m ml.riesgo_justin.inference --historical contratos\fixtures\historico-semanal --calendar contratos\fixtures\calendario-mock.json --models models --version mock-v1 --year 2025 --week 2 --run-id demo-local --mode mock --output outputs\alertas-mock.jsonl
python -m unittest discover -s tests -t . -v
python -m pip install -e ".[dashboard]"
python -m streamlit run dashboard\app.py
```

El entrenamiento produce métricas pero actualmente no completa la persistencia de modelos en este Windows; inferencia indicará `modelo_no_disponible`. Para streaming local se necesitará un Hadoop/Windows compatible con operaciones de archivo y checkpoint. Para Kafka: agregar el connector Spark-Kafka compatible con Spark/Scala, configurar `KAFKA_BOOTSTRAP_SERVERS` y los tópicos conforme al contrato; no se verificó comando exitoso de ese modo.

## 9. Pruebas ejecutadas y resultados reales

- `python -m unittest discover -s tests -t . -v`: **19 pruebas, 108.519 s, OK** (5 esquema/fixtures, 9 temporales, 3 estado streaming, 2 preparación dashboard).
- `python -m unittest tests.streaming.test_event_state tests.dashboard.test_dashboard_data -v`: **5 pruebas, OK**.
- `streamlit.testing.v1.AppTest.from_file('dashboard/app.py').run()`: **0 excepciones**, cargando fixtures; mostró warning visible de GeoJSON sin geometría. No es una auditoría visual real en navegador.
- `python -m ml.riesgo_justin.training --output models`: terminó exit 0 y creó el manifiesto de resultados; 12 candidatos comparados, métricas de test para ambos algoritmos en las seis combinaciones. En las seis guardas se registró `persistencia: fallida`; no hay recarga verificable de `PipelineModel`.
- Inferencia batch, origen 2025 semana 2: exit 0, 144 alertas en `outputs/alertas-mock.jsonl`; 144 con `modelo_no_disponible`, 0 scores, 0 niveles. La salida contiene 23 campos por fila.
- `python -m streaming.job --source mock-files --mock-dir contratos\fixtures\stream-events --state-db streaming\state\smoke.sqlite --checkpoint streaming\checkpoints\smoke --output-dir streaming\output\smoke --once`: **falló antes de procesar** al listar el archivo JSON stream; `UnsatisfiedLinkError NativeIO$Windows.access0`. No fue una prueba Kafka ni una prueba funcional de la consulta.
- `python -m compileall -q ml streaming dashboard tests`: exit 0. Docker build no ejecutado (daemon inactivo).

## 10. Resultados de modelos con datos sintéticos

**Estos datos, etiquetas, folds y métricas son mock determinista. No son evidencia epidemiológica, ni estimación del desempeño real, ni alertas calibradas.** Manifiesto: `models/mock-v1/manifest.json`. Cada candidato validó en 2024; refit de evaluación hasta objetivo 2024 y test separado por año objetivo 2025–2026. P/R/F1/AUC redondeados a 3 decimales; matriz es TN/FP/FN/TP.

### Validación temporal mock (2024)

| Enfermedad / h | RF: P;R;F1;AUC; matriz | GBT: P;R;F1;AUC; matriz | N (positivos/negativos) |
|---|---|---|---:|
| dengue / 2 | P 0.087; R 0.042; F1 0.057; AUC 0.654; TN/FP/FN/TP 823/115/251/11 | P 0.076; R 0.042; F1 0.054; AUC 0.631; TN/FP/FN/TP 804/134/251/11 | 1200 (262/938) |
| dengue / 3 | P 0.210; R 0.160; F1 0.182; AUC 0.551; TN/FP/FN/TP 780/158/220/42 | P 0.215; R 0.168; F1 0.188; AUC 0.481; TN/FP/FN/TP 777/161/218/44 | 1200 (262/938) |
| dengue / 4 | P 0.194; R 0.156; F1 0.173; AUC 0.647; TN/FP/FN/TP 768/170/221/41 | P 0.213; R 0.179; F1 0.195; AUC 0.623; TN/FP/FN/TP 764/174/215/47 | 1200 (262/938) |
| leptospirosis / 2 | P 0.000; R 0.000; F1 0.000; AUC 0.468; TN/FP/FN/TP 1094/100/6/0 | P 0.000; R 0.000; F1 0.000; AUC 0.463; TN/FP/FN/TP 1098/96/6/0 | 1200 (6/1194) |
| leptospirosis / 3 | P 0.000; R 0.000; F1 0.000; AUC 0.450; TN/FP/FN/TP 1092/102/6/0 | P 0.000; R 0.000; F1 0.000; AUC 0.543; TN/FP/FN/TP 1080/114/6/0 | 1200 (6/1194) |
| leptospirosis / 4 | P 0.000; R 0.000; F1 0.000; AUC 0.497; TN/FP/FN/TP 1071/123/6/0 | P 0.007; R 0.167; F1 0.013; AUC 0.529; TN/FP/FN/TP 1049/145/5/1 | 1200 (6/1194) |

### Test temporal mock (objetivo 2025–2026; no se usó para selección)

| Enfermedad / h | RF: P;R;F1;AUC; matriz | GBT: P;R;F1;AUC; matriz | N (positivos/negativos) |
|---|---|---|---:|
| dengue / 2 | P 0.250; R 0.040; F1 0.068; AUC 0.632; TN/FP/FN/TP 1710/63/510/21 | P 0.567; R 0.256; F1 0.353; AUC 0.732; TN/FP/FN/TP 1669/104/395/136 | 2304 (531/1773) |
| dengue / 3 | P 0.295; R 0.073; F1 0.118; AUC 0.657; TN/FP/FN/TP 1680/93/492/39 | P 0.509; R 0.224; F1 0.311; AUC 0.697; TN/FP/FN/TP 1658/115/412/119 | 2304 (531/1773) |
| dengue / 4 | P 0.364; R 0.173; F1 0.235; AUC 0.671; TN/FP/FN/TP 1612/161/439/92 | P 0.451; R 0.267; F1 0.336; AUC 0.720; TN/FP/FN/TP 1600/173/389/142 | 2304 (531/1773) |
| leptospirosis / 2 | P 0.000; R 0.000; F1 0.000; AUC 0.577; TN/FP/FN/TP 2284/22/22/0 | P 0.000; R 0.000; F1 0.000; AUC 0.574; TN/FP/FN/TP 2252/54/22/0 | 2328 (22/2306) |
| leptospirosis / 3 | P 0.000; R 0.000; F1 0.000; AUC 0.616; TN/FP/FN/TP 2294/12/22/0 | P 0.000; R 0.000; F1 0.000; AUC 0.599; TN/FP/FN/TP 2215/91/22/0 | 2328 (22/2306) |
| leptospirosis / 4 | P 0.000; R 0.000; F1 0.000; AUC 0.549; TN/FP/FN/TP 2238/68/22/0 | P 0.000; R 0.000; F1 0.000; AUC 0.570; TN/FP/FN/TP 2210/96/22/0 | 2328 (22/2306) |

La validación tuvo dengue 262 positivos/938 negativos por horizonte y leptospirosis 6/1.194. En test, dengue 531/1.773 y leptospirosis 22/2.306. La cobertura positiva baja de leptospirosis y métricas muy distintas entre validación/test dejan su comportamiento no fiable incluso como referencia sintética. Cuatro features climáticas fueron excluidas porque no tenían ningún valor conocido en el corte de entrenamiento. Las seis persistencias fallaron por el runtime Hadoop/Windows.

## 11. Requisitos del enunciado cumplidos, parciales y pendientes

**Cumplidos en software/mock:** dos enfermedades y horizontes 2–4; RF y GBT MLlib; calendario explícito; features rezagadas; canal/endemia con desviación muestral; etiqueta estricta y null por falta de objetivo; validación temporal sin split aleatorio; métricas Recall/F1/AUC/precisión/confusión y soportes; formato de alertas; filtros de dashboard y ranking por provincia.

**Parciales:** modelos entrenan/evalúan, pero PipelineModel no persiste; inferencia genera estados sin score; SQLite combina eventos, pero no recalcula inferencia ni publica alertas; Structured Streaming está escrito, pero el smoke file-source no inició; dashboard corre con fixture y admite GeoJSON real por ruta, pero fixture no puede mostrar mapa.

**Pendientes:** datos MSP y fuentes reales; calendario MSP verificado; evidencia PDF oficial; disponibilidad/revisiones históricas reproducibles para as-of; métricas reales; PipelineModel persistido/recargado en runtime objetivo; Kafka real y checkpoint durable; salida `alertas-riesgo` end-to-end; geometría oficial 24 provincias; test visual/Compose; auditoría independiente y evaluación integrada.

## 12. Dependencias pendientes de José Luis

- Histórico Parquet y manifiesto de calidad reales en `HISTORICAL_PATH`, con cobertura, nulos y metadatos fieles de fechas de disponibilidad/revisión.
- Tabla de correspondencia epidemiológica oficial y evidencia de verificación MSP (incluida semana 53 y borde de año).
- GeoJSON FeatureCollection WGS84 con 24 Polygon/MultiPolygon y `provincia_id` consistente.
- Topics `casos-reportados` y `clima` realmente disponibles con payload/schema/versiones y semántica de fecha de corte/revisiones acordadas; endpoints/listeners para host.
- Versiones comunes de Python/Java/Spark/Scala/conector Kafka; Kafka/HDFS accesibles desde proceso Justin, bootstrap y rutas HDFS.
- Política acordada de snapshot/warm-up, replay, eventos tardíos y propagación de revisiones a alertas posteriores. No se modificó unilateralmente el contrato.

## 13. Limitaciones, riesgos y deuda técnica

- Bloqueo principal local: falta Hadoop nativo de Windows; `PipelineModel.write().save()` falla al ejecutar `FileOutputCommitter.setupJob` (`HADOOP_HOME`/`winutils.exe` ausentes). El pipeline ML en el clúster Linux aún debe persistir y recargarse.
- Imputación ignora para el mock las cuatro features climáticas estructuralmente vacías; data real podría cambiar el schema de columnas utilizadas y exigir nueva versión del modelo/manifiesto.
- Solo se usó fold de objetivo 2024 para seleccionar; no se implementó fold 2023. Selección fallback puede incumplir la precisión mínima cuando ninguno es elegible; manifiesto lo registra.
- No hay calibración de scores ni validación clínica/epidemiológica; cortes 0.30/0.70 son provisionales.
- `as_of` no es evaluable con timestamps históricos mock nulos; no debe presentarse como operativo.
- Streaming carece de warm-up/estado provincial integrado a `build_features`, cálculo de alertas, envío Kafka y reinicio probado. SQLite single-process y outbox sin publicador; sin exactly-once.
- Revisión de datos históricas se fija en 1 y cambio de datos no asigna revisión de alerta monotónica; requiere diseño y pruebas.
- Dashboard no tiene consumidor Kafka, HDFS directamente no está implementado en su adaptador, y su mapa depende de geometría real. Dockerfile no probado.
- Advertencias de WindowExec por ventanas globales al ordenar calendario; adecuado a fixture local, requiere evaluar escala en el clúster.
- No hay commits ni pushes. `models/` y `outputs/` son locales e ignorados por Git.

## 14. Instrucciones para sustituir mocks por datos reales

1. No edites `CONTRATO_INTEGRACION_Justin_Jose_Luis.md` unilateralmente. Recibe de José Luis rutas, calendario, historial y manifiesto conforme al contrato; valida esquema, 24 IDs, unicidad, cobertura, fechas, fuente y disponibilidad antes de entrenar.
2. Configura `HISTORICAL_PATH`, `GEOJSON_PATH`, `MODELS_PATH`, `CHECKPOINT_PATH`, `KAFKA_BOOTSTRAP_SERVERS`, topics y `MODEL_VERSION` al runtime acordado. Pasa a entrenamiento `--historical` y `--calendar` con fuentes reales verificadas; no uses `--mode as_of` sin timestamps históricos verificables.
3. Ejecuta persistencia/recarga de PipelineModel en Linux/Compose con compatible Spark/Scala/Hadoop. Conserva manifiestos y resultados bajo nueva versión no-mock; nunca sobreescribas/promuevas `mock-v1`.
4. Configura GeoJSON con `GEOJSON_PATH_LOCAL` e histórico local con `HISTORICAL_PATH_LOCAL` al dashboard. Confirma join por código, todas las provincias y visualización de datos sin geometría como gris.
5. Instala el connector Spark-Kafka con versión compatible y prueba integración real en ambos órdenes, duplicados, revisiones, warm-up, reinicio del mismo checkpoint y publicación/upsert. Antes, acuerda cómo revisiones reemiten la alerta lógica y sus orígenes posteriores.
6. No declares modo operativo ni resultado real hasta completar cobertura/as-of y validar toda la ruta con fuentes verificables. Mocks no se mezclan con modelos, runs ni resultados reales.

## 15. Aspectos que deberá verificar una auditoría independiente

- Releer el contrato y enunciado, confirmar no hubo cambios de interfaces/archivos de José Luis y revisar estado sin commits.
- Verificar derivación manual de t−1…t−4, semana 53, huecos, nulos, canal, etiqueta futura y no fuga.
- Revisar si la división de fechas objetivo evita que una etiqueta de train llegue más allá del origen validado; evaluar folds adicionales 2023 y cobertura mínima por enfermedad.
- Recalcular métricas desde artefactos y confirmar persistencia, versiones de librerías, metadata, schemas de features/imputación y recarga real del PipelineModel.
- Verificar que ningún score se interpreta como probabilidad calibrada y que umbrales se justifican solo con validación.
- Auditar manejo exacto de UTC, event_id, schema, conflictos, stale revisions, eventos tardíos, idempotencia/outbox, checkpoint y crash entre persistencia/publicación.
- Confirmar que alertas incluyen todas las 24×2×3 combinaciones cuando el calendario/modelo lo permite, ids y estados válidos, y que no leen datos posteriores al origen.
- Validar Parquet nativo, Kafka real, GeoJSON EPSG:4326, dashboard en navegador y Docker/Compose sin fallback silencioso a mock.
- Repetir pruebas con fuentes entregadas por José Luis; separar resultados mock de resultados reales y documentar cada bloqueo con evidencia.
