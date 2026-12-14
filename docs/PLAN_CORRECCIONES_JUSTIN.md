# Plan incremental de correcciones — módulo Justin

**Objetivo:** llegar a una demostración reproducible y auditable del flujo local `Kafka de pruebas → Spark Structured Streaming → modelo persistido → Kafka alertas-riesgo → dashboard`, y luego integrar las entradas/salidas con José Luis. Este documento es un plan; **ninguna etapa se ejecutó aquí**. No autoriza editar el Compose compartido, el contrato, HDFS o módulos de José Luis.

## Condiciones de ejecución

- Usar explícitamente `wsl -d Ubuntu-24.04`; no instalar Spark, Kafka, Java o Python globalmente.
- Crear un Compose paralelo de desarrollo (`docker-compose.justin-dev.yml` o nombre acordado). El archivo compartido `docker-compose.yml` queda para un acuerdo explícito de integración.
- No borrar volúmenes ni datos al detener servicios. Usar `RUN_ID` y rutas de checkpoint nuevas por ejecución; reservar el mismo checkpoint para probar reinicio.
- Mantener los artifacts mock etiquetados; métricas sintéticas son una comprobación de software, no de desempeño epidemiológico.
- Antes de escribir código en cada etapa, releer `AGENTS.md`, `docs/estado-justin.md` y el contrato como propuesta. Obtener/ubicar `PLAN_CODEX_JUSTIN.md`, que faltó en el checkout auditado.

## Perfil de recursos para 16 GB host / 7.7 GiB visibles en WSL

| Servicio/proceso | Límite inicial | Configuración |
|---|---:|---|
| Ubuntu + Docker + reserva kernel | 1.25 GiB mínimos | Dejar espacio para caché/daemon; no contar swap como memoria de trabajo. |
| Kafka KRaft (un broker + controller) | 1.25 GiB | Un solo proceso/contendor para el demo, un partition por topic al inicio, retención corta de fixture. |
| Spark local | 2.5 GiB | `local[2]`, driver 2 GiB, `spark.sql.shuffle.partitions=4`; sin master/worker aparte. |
| Dashboard | 512 MiB | Streamlit + cliente Kafka; no cargar todo el histórico a la vez fuera del fixture pequeño. |
| Margen operativo | ~2.2 GiB | IDE, kernel, file cache y picos de pruebas. |

El total de límites de servicio es ~4.25 GiB. Medir el consumo real antes de subirlo. Fixture Parquet existente: ~2 MB; imágenes oficiales no están en el Docker local. Descarga inicial propuesta y no ejecutada: `docker compose -f docker-compose.justin-dev.yml pull`. La imagen Spark oficial pesa alrededor de 0.8 GB comprimida y Kafka 4.4.0 ~229 MB; los tamaños cambian con la publicación. Datos mutables del broker, checkpoint y estado deben usar volúmenes nombrados Linux, no la carpeta compartida `/mnt/d`, para no degradar I/O. Dejar modelos/salidas dev versionados en volúmenes separados por `MODEL_VERSION`/`RUN_ID`.

## A. Preparar entorno Linux reproducible

### Tareas

1. Fijar la primera combinación para Justin en el entorno de desarrollo: Spark/PySpark 4.3.0, Scala 2.13, Java 17, Python 3.11+ (Ubuntu 3.12.3 sirve), Hadoop client 3.5.0 solo si se prueba HDFS, conector `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0` y Kafka broker 4.4.0 como candidato de desarrollo. Spark y Hadoop comparten compatibilidad declarada con Java 17; Kafka 4.4.0 también soporta Java 17. Acordar con José Luis antes de usar esas versiones para integración final.
2. Añadir Compose de desarrollo aislado con solo broker Kafka KRaft, un contenedor de Spark local y dashboard. Sin NameNode/DataNode nuevos, Spark master/worker, ZooKeeper o nuevos servicios de coordinación. La app se conecta por `kafka:9092`; un productor/controlador de fixture puede ejecutarse como comando de prueba desde el broker.
3. Montar el repo de `/mnt/d/sistema-alerta-brotes-justin` como código. Construir entornos dentro de imágenes: Spark base `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu`; Kafka `apache/kafka:4.4.0`; dashboard en imagen Python fijada con dependencias lockeadas. No hacer `pip install` sobre Python Ubuntu.
4. Incorporar el connector Spark Kafka como paquete exactamente alineado con Spark/Scala (pre-resuelto al build o mediante `--packages` si Maven Central está accesible). Congelar imagen por tag/digest y lock de dependencias del dashboard en una etapa de código posterior.
5. Para pruebas batch y de modelos, guardar temporalmente bajo volumen de dev y leer fixture Parquet directamente por Spark. No se necesita HDFS para el objetivo local. Mantener HDFS instalado en `/opt/hadoop` sin iniciarlo; cuando se necesite validar HDFS, usar endpoints/rutas acordadas y una prueba de solo lectura primero.

### Archivos que afectarían

`docker-compose.justin-dev.yml` (nuevo, independiente), `Dockerfile` de Spark dev (nuevo solo si el paquete del connector/dependencias requiere derivación), Dockerfile/dependencias del dashboard, `.env.example` solo con acuerdo y sin secretos, `pyproject.toml`/lock del dashboard si se acuerda fijar dependencias, `README.md` con comandos del perfil dev y `docs/estado-justin.md` para registro de fase. No editar `docker-compose.yml`, contrato o módulos ajenos.

### Comandos propuestos (a ejecutar en fase A, no en esta auditoría)

```powershell
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && java -version && python3 --version && /opt/hadoop/bin/hadoop version'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml config'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml pull'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml up -d kafka'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml ps'
```

### Dependencias

Docker Engine 29.8.1/Compose 5.5.1 accesibles desde Ubuntu, acceso a registry/Maven al descargar imágenes/dependencias, nombre de tag oficial publicado, capacidad de disco de los volúmenes y acuerdo de versiones antes de integrarse con José Luis. Si no hay red en fase A, documentar y resolver el acceso; no instalar software global.

### Criterios verificables

- `docker compose ... config` valida el Compose aislado; imagen y contenedor muestran Spark 4.3.0/Scala 2.13/Java 17/Python disponible y Kafka 4.4.0; `java -version` en la imagen coincide.
- Kafka KRaft levanta saludable, lista topics y conserva el log tras reiniciar el mismo volumen.
- Ejecutar `python -m ml.riesgo_justin` dentro de la imagen Spark y obtener `sum(1..3)=6`.
- RAM combinada observada se mantiene dentro del presupuesto inicial; checkpoint y DB están en volumen Linux. HDFS previo sigue sin iniciar ni modificarse.

## B. Corregir cuestiones metodológicas de ML

### Tareas

1. Formalizar mediante calendario aportado/validado el mapeo `(anio, semana_epidemiologica) ↔ fechas`; verificar inicio/fin, cruce de año y semana 53. La fixture manual `serie-manual-mock.json` sirve para tests sintéticos únicamente.
2. Ampliar validación de histórico para rechazar claves que no estén en calendario, filas sin fechas/IDs/corte requeridos, valores no finitos y semanas no presentes; medir la cuadrícula de 24 provincias por semana entregada (el origen informa nulos, no inventa filas futuras). Conservar `0` confirmado distinto de null.
3. Mantener cálculo de lags por calendario, probar lluvia/casos t−1…t−4 a mano, semana faltante, semana 53 y cambio de año. Agregar prueba que cambie todos los valores futuros y demuestre que `FEATURE_COLUMNS` en el origen no cambia.
4. Tratar fecha de disponibilidad de predictores, labels y datos del baseline por separado. No permitir reportar `as_of` si faltan timestamps verificables. No inferir timestamp desde `fecha_corte`. Para una futura evaluación as-of, cada predictor, observación histórica del canal y label debe estar disponible a su corte de entrenamiento/validación, conservando revisiones/snapshots fuente.
5. Hacer walk-forward cronológico: validación de objetivos 2023 y 2024 (entrena solo con etiquetas cuyo objetivo/availability cabe antes del corte); hiperparámetros/selección/umbrales solo con esas validaciones; test 2025–26 queda intocable hasta congelar selección. Ajustar `Imputer` dentro de cada fit temporal y congelar la lista de features usada por modelo.
6. Documentar distribución de clases y criterio mínimo de soporte por enfermedad/horizonte. Si la partición carece de una clase o positivos suficientes, marcar AUC no definida/estimación no fiable y no forzar selección. Comparar desbalance (pesos de clase/umbral) exclusivamente dentro de validación; no generar mejores métricas sintéticas como sustituto de datos MSP.
7. Separar score no calibrado de probabilidad; dejar umbrales 0.30/0.70 como provisionales hasta análisis en folds, costos FN/FP y decisión documentada. El recall prioritario se justifica por costo sanitario de omitir, con cantidad de falsas alarmas visible.

### Archivos que afectarían

`ml/riesgo_justin/features.py`, `validation.py`, `training.py`, `schemas.py` si la validación de fechas lo requiere sin romper campos, `tests/ml/test_temporal_features.py`, `tests/ml/test_fixture_contract.py`, nuevas pruebas bajo `tests/ml/`, calendario/series de prueba claramente mock y manifiesto del modelo. Cualquier calendario o schema real entra tras validación y sin modificar el contrato compartido.

### Comandos propuestos

```powershell
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm spark python -B -m unittest tests.ml.test_temporal_features tests.ml.test_fixture_contract -v'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm spark python -B -m unittest discover -s tests/ml -t . -v'
```

### Criterios verificables

- Esperados manuales para t−1…t−4, suma estricta y casos quedan en tests; faltante en calendario no se sustituye por la fila anterior.
- Target t+h solo se incorpora en `y_*`; cambiar casos/clima futuros no cambia el vector del origen.
- Pruebas muestran que transformaciones de validación se ajustan solo en training; los objetivos/fechas elegibles no cruzan el límite temporal.
- Tests de `0`, `null`, revisiones y fecha de disponibilidad. En ausencia de availability se excluye/declara no evaluable; nada se presenta como as-of.
- Reporte de clases por cada corte, matriz de confusión/Recall/F1/AUC y regla para AUC no definida; ningún ganador de validación reemplaza al test.

## C. Entrenar, guardar y recargar modelos

### Tareas

1. Ejecutar RF y GBT MLlib en las seis combinaciones (dos enfermedades × horizontes 2/3/4), con la validación ya corregida. Registrar métricas de los dos algoritmos y solo promover ganador que cumpla regla de selección documentada.
2. Guardar pipeline completo (incluye imputador, assembler y estimador) en un path nuevo de versión `mock-*` durante desarrollo. No sobrescribir artefactos sin comprobar. Local primero para aislar filesystem; destino HDFS solo una vez acordado y probado.
3. En un proceso/SparkSession nuevo, cargar cada ganador con `PipelineModel.load`; contrastar metadata del pipeline, versiones Spark/Scala/JDK, orden y tipo de columnas, imputadores y resultados de transformación reproducibles.
4. Generar `manifest.json` con código/revisión, runtime, schema/orden de features, features excluidas (si todas nulas), política y cortes, modo disponibilidad, calendario, algoritmo por target, métricas, umbrales, mock/fuente, fecha real entrenamiento y ubicación del modelo. No marcar `persistencia=ok` hasta cargar y puntuar.

### Archivos que afectarían

`ml/riesgo_justin/training.py`, `inference.py` solo si el contrato de modelo necesita metadata compatible, pruebas nuevas en `tests/ml/`, estructura versionada bajo `models/` (ignorada, no fuente) y `docs/estado-justin.md` con resultados. No subir artefactos grandes sin decidir su repositorio/almacenamiento.

### Comandos propuestos

```powershell
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm spark python -B -m ml.riesgo_justin.training --historical contratos/fixtures/historico-semanal --calendar contratos/fixtures/calendario-mock.json --output /models --mode retrospectivo'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm spark python -B -m unittest tests.ml.test_model_persistence -v'
```

La prueba `test_model_persistence` es un nombre futuro para crear, no existe en este checkout. Un test debe iniciar una segunda sesión para cargar; no es suficiente inspeccionar `metadata` o un exit code 0.

### Criterios verificables

- Los seis ganadores existen en la versión nueva, cada `PipelineModel` carga en sesión limpia y puntúa fixture.
- Features efectivas de inferencia coinciden con las entrenadas; no falta ni se reordena columna.
- El manifiesto dice `mock: true`, mantiene métricas mock separadas, muestra errores de persistencia si los hay y nunca reporta modelo disponible sin recarga y score comprobados.

## D. Inferencia batch con scores sobre datos sintéticos

### Tareas

1. Entrenar/cargar versión `mock-vN` y procesar origen elegido en calendario de mock que tenga t−4 y objetivos t+2…t+4 en calendario.
2. Validar cada registro de alerta contra los 23 campos `ALERT_SCHEMA`; ID lógico, versión, run, origen, horizonte, target y fechas deben derivarse del calendario. `estado=ok` requiere score finito en [0,1]; `modelo_no_disponible`/`datos_insuficientes` obliga score y nivel null.
3. Confirmar que la salida no incorpora casos de t+h como features y que disponibilidad/`modo=mock` aparece en cada fila. Las métricas de entrenamiento del mock no se muestran como resultado real.

### Archivos que afectarían

`ml/riesgo_justin/inference.py`, `schemas.py`/validación del output si fuese necesario, pruebas en `tests/ml/`, `contratos/fixtures/alertas-mock.jsonl` solo por acuerdo si el fixture cambia; ninguna modificación al contrato.

### Comando propuesto

```powershell
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm spark python -B -m ml.riesgo_justin.inference --historical contratos/fixtures/historico-semanal --calendar contratos/fixtures/calendario-mock.json --models /models --version mock-vN --year 2025 --week 2 --run-id batch-smoke-01 --mode mock --output /outputs/batch-smoke-01.jsonl'
```

### Criterios verificables

- Si el fixture permite todas las 24 provincias y targets, 144 alertas (24×2×3) con score real de estimador recargado; ninguna fila `modelo_no_disponible`; score finito/estado correcto y esquema contractual. Si el calendario/fixtures limitan una salida, el test la explica, no fabrica targets.
- CSV/JSON output pasa validación estructural y el dashboard lo puede leer sin ocultar el modo mock.

## E. Structured Streaming local completo con Kafka

### Tareas

1. Crear tópicos locales `casos-reportados`, `clima`, `alertas-riesgo` con una partición para smoke. Publicar al menos cuatro semanas previas de warm-up, luego origen t; usar misma provincia/código/fechas por key y guardar replay speed/config para no depender de servicios externos.
2. Llevar Kafka key junto a `topic`/`value`; validar key con `provincia_id|anio|semana:02`, JSON UTF-8/schema_version 1, tipos/nulls permitidos, event_id/revisión, rangos y que las dos mitades coincidan en key/fechas/nombre. Mantener versiones tardías y rechazos observables.
3. Emparejar eventos de ambos tópicos y actualizar estado solo con revisiones superiores. Construir exactamente las mismas features que batch a partir de historia consumida más warm-up, sin consultar semanas futuras del Parquet. Confirmar `MODEL_VERSION` cargada y manifest/schema válido antes de procesar alertas.
4. Calcular las seis predicciones para cada provincia/origen y emitir Kafka `alertas-riesgo` con clave lógica y `revision_alerta`. Reintentos conservan identidad lógica. Elegir/documentar estrategia de recuperación: completar el SQLite/outbox con lector/publicador y `batch_id`, o usar Spark state/checkpoint + sink y consumidor/upsert por clave. No mantener las dos estrategias parcialmente.
5. Diseñar el test de falla en límites: caída antes del commit de estado, luego de estado y antes de publicación, luego de publicación y antes de checkpoint. Reanudar mismo checkpoint y demostrar salida recuperable sin perder última revisión. Una deduplicación de SQLite sola no es criterio de éxito.
6. Definir retención/limpieza de la base/checkpoint por `RUN_ID`; no hay watermark hoy. Establecer política explícita para revisiones tardías que recalculen alertas anteriores y para el estado final del replay.

### Archivos que afectarían

`streaming/job.py`, `streaming/state.py`, reutilización compartida de funciones en `ml/riesgo_justin/features.py`, `inference.py` o módulo de inferencia streaming bajo `streaming/`, `tests/streaming/` y fixtures nuevas de `tests/streaming/`. El contrato no se altera; discrepancias se llevan a acuerdo.

### Comandos propuestos

```powershell
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml up -d kafka'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm spark python -B -m unittest discover -s tests/streaming -t . -v'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm spark python -B -m streaming.job --source kafka --run-id local-smoke-01'
```

Los flags `--run-id`/`--model-version` del comando son propuesta para agregar, no existen hoy en `streaming.job`. Para publicar fixture, usar un contenedor Kafka CLI del mismo Compose; no usar productor externo de José Luis.

### Criterios verificables

- Eventos llegan en ambos órdenes; se produce al combinar segundo evento; repetido no cambia alerta lógica; revisión vieja no revierte la nueva; revisión más alta actualiza `revision_alerta`; mensaje key/payload discrepante queda en rechazo auditable.
- El warm-up permite calcular t−1…t−4 sin Parquet futuro. Features de streaming coinciden con batch para las mismas semanas.
- Consumer independiente de Kafka lee `alertas-riesgo`, todas las alertas previstas tienen versión/run/fechas/revisiones válidas; restart con mismo checkpoint recupera y no pierde el output de la ventana de falla.
- Se reporta al menos una entrega física repeatable como upsert lógico, sin afirmar exactly-once extremo a extremo.

## F. Dashboard con alertas del pipeline y geometrías de prueba

### Tareas

1. Agregar consumidor explícito del topic `alertas-riesgo` o una capa materializada claramente ligada al tópico. Elegir según dependencias mínimas; si consume Kafka, usar cliente fijado y hacer polling limitado/refresh Streamlit, dedupe por `alerta_id` y última `revision_alerta`.
2. Hacer la fuente visible como Kafka/mock/archivo; si falla Kafka, mostrar estado de error y no conmutar silenciosamente a fixture. Permitir selección por enfermedad, origen, horizonte, run y versión.
3. Generar geometrías sintéticas de 24 provincias (rectángulos no superpuestos, válidos, EPSG:4326, códigos sintéticos iguales a IDs de fixture); rotular el mapa y leyenda como geometría MOCK. Testear unión por `provincia_id`, score sin dato gris, ranking descendente con empate por código y series de casos/lluvia con aviso retrospectivo.
4. Confirmar visualmente que el browser embebido/Docker abre la UI, que el mapa representa los polígonos locales y que una nueva alerta del broker aparece al siguiente ciclo de actualización. Evitar tiles externos para el smoke visual si se puede usar fondo local simple.
5. Mantener cache solo para mapa/histórico estático; alertas y revisiones no deben permanecer congeladas por cache.

### Archivos que afectarían

`dashboard/app.py`, `dashboard/data.py`, `dashboard/Dockerfile`, dependencias fijadas del dashboard, `tests/dashboard/`, geometrías solo mock bajo `tests/dashboard/fixtures/` o una fixture nueva claramente etiquetada. `contratos/fixtures` es carpeta compartida: no añadir allí geometrías/protocolos sin acuerdo.

### Comandos propuestos

```powershell
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm dashboard python -B -m unittest discover -s tests/dashboard -t . -v'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml up -d dashboard'
```

### Criterios verificables

- Smoke visual en navegador con 24 polígonos mock y uniones por código, leyenda/estado correcto, sin afirmar cartografía oficial.
- Emitir nueva alerta al broker actualiza interfaz dentro del ciclo de polling elegido, sin reiniciar proceso.
- Datos sintéticos y errores Kafka son visibles; error no habilita alerta mock automáticamente.

## G. Pruebas funcionales, recuperación y cierre de auditoría

### Tareas

1. Ejecutar por separado pruebas unitarias Spark/ML, unitarias SQLite/dashboard, smoke de entrenamiento/recarga, batch score, integración Kafka local, reinicio/checkpoint y smoke visual. Anotar comando, conteo, tiempo, estado y artefactos en `docs/estado-justin.md` una vez se trabaje la fase.
2. Conservar una ejecución limpia identificada por `RUN_ID` que recorra producer de fixtures → topics de entrada → Structured Streaming/modelo → topic alertas → dashboard. Guardar logs, manifest, estadísticas y capturas para el informe académico; identificar todo como mock.
3. Repetir reinicio de broker/driver con persistencia del volumen y reinicio con checkpoint compartido; testear fallback de servicio caído, alerta sin features, revisión y salida de modelo no disponible.
4. Revisar que no haya fuga, score no calibrado, cero/null indistinguibles, o `as-of` falso; no ajustar el modelo mirando test 2025–26. Luego contrastar el contrato campo por campo con José Luis y solicitar acuerdo para toda diferencia.
5. Ejecutar auditoría de cierre independiente y dictaminar preparación por separado para local mock y para datos reales. Las tareas de esta etapa no ejecutan ni sustituyen la fase 7 solicitada como fuera de alcance en la auditoría actual.

### Archivos que afectarían

Tests existentes `tests/ml/`, `tests/streaming/`, `tests/dashboard/`; documentación `docs/estado-justin.md`, `README.md`, evidencias mock en salida segregada; contrato solo si ambos acuerdan una nueva revisión. Ninguna edición de ingesta/productores/cartografía/Compose de José Luis sin autorización/consenso.

### Comandos propuestos

```powershell
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml run --rm spark python -B -m unittest discover -s tests -t . -v'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml ps'
wsl -d Ubuntu-24.04 -- bash -lc 'cd /mnt/d/sistema-alerta-brotes-justin && docker compose -f docker-compose.justin-dev.yml logs --no-color --tail=200 kafka spark dashboard'
```

Para detener servicios sin borrar datos: `docker compose -f docker-compose.justin-dev.yml stop`. No ejecutar `down -v`, `docker volume prune`, `docker system prune`, `docker image prune`, ni reset de HDFS para esta secuencia. Usa un checkpoint nuevo para cada replay limpio; reutiliza el existente solo para la prueba de recuperación.

### Criterios de aceptación final

- `unittest discover` verde dentro del entorno fijado, con suite clasificada por unitarias, smoke e integración local; las pruebas Spark no se reportan como ejecutadas fuera de Spark.
- Modelo cargable en proceso limpio, inferencia batch `mock` con scores MLlib válidos; streaming integrado, salida Kafka consumible y dashboard reflejando revisiones nuevas.
- Recovery test demuestra continuidad con el mismo checkpoint/volúmenes, `alerta_id` lógico estable y revisión ascendente. No se afirma exactly-once.
- Todas las métricas/mock/geometrías se identifican mock. As-of queda bloqueado hasta tener disponibilidad histórica verificable. Ningún resultado sintético se presenta como desempeño sanitario.
- José Luis entrega y acuerda Parquet/manifiesto, calendario, tópicos/keys, geometría y versiones. La integración final solo se declara apta después de repetir pruebas contra esas entradas reales y contra el Compose compartido acordado.

## Dependencias y referencias de entorno

- Spark 4.3.0 declara Java 17/21/25, Scala 2.13 y Python 3.11+; PySpark usa Hadoop 3.5+ por defecto en su paquete. Ver [Spark](https://spark.apache.org/docs/latest/) y [PySpark](https://spark.apache.org/docs/latest/api/python/getting_started/install.html).
- Hadoop 3.5.0 soporta Java 17 (servidor y cliente) y 21 cliente: [Hadoop 3.5.0](https://hadoop.apache.org/docs/r3.5.0/).
- Kafka 4.4.0 soporta Java 17 para broker; Spark Kafka connector debe ser Scala `_2.13`, versión 4.3.0 para Spark 4.3.0. Revisar [compatibilidad Kafka 4.4](https://kafka.apache.org/44/getting-started/compatibility/), [Java de Kafka](https://kafka.apache.org/44/operations/java-version/) y [descargas/imagen oficial Kafka](https://kafka.apache.org/downloads/).
- Las imágenes oficiales consultadas son [Apache Spark](https://hub.docker.com/_/spark), [Apache Kafka](https://hub.docker.com/r/apache/kafka/) y [Apache Hadoop](https://hub.docker.com/r/apache/hadoop). No son imágenes descargadas por esta auditoría.
