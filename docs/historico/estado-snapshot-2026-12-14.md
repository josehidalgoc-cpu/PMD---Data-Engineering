# Estado del módulo de Justin

**Actualizado: 14-12-2026 (America/Bogota).** Workspace integrado: `_integration/integrado`. Contrato v1.0 aún propuesto; sin commits ni pushes.

## Resultados observados

- Runtime WSL2 Ubuntu-24.04/Docker. Se conservan Hadoop 3.3.6, Kafka 3.8.0, Spark 3.5.3, Scala 2.12 y Java 17. No se usó Hadoop nativo Windows ni se instalaron dependencias globales.
- Raw `a08ba63` organizado en rutas HDFS contractuales mediante renombrado, sin duplicar bloques. `locations.json` conserva procedencia. Se validaron los 378 SHA-256 de PDFs y se reutilizaron los extractores upstream. Las revisiones negativas/huecos no se convirtieron en cero.
- Histórico REAL Parquet Snappy en `/processed/historico-semanal`: 8.688 filas, 362 semanas × 24 provincias, hasta 2026-12-05. 0 claves duplicadas, 0 semanas con cardinalidad incorrecta, 0 valores negativos/no finitos inválidos. Metadatos de ingesta, calidad y cobertura por provincia/año/semana publicados en `/processed/_metadata`.
- Casos recuperados: 6.274 observaciones de dengue y 6.002 de leptospirosis; faltantes conservados como null. CHIRPS semanal exige siete días. Se integró densidad del censo 2022 ya incluido, con referencia constante y procedencia secundaria explícita.
- Se entrenaron RF y GBT con desarrollo temporal hasta 2024 y test separado 2025–2026. Se seleccionaron tres GBT para dengue y tres RF para leptospirosis. Seis PipelineModel reales persistidos bajo `/models/real-a08ba63-v1`, recargados por un proceso Spark distinto: `persistence_verified=true`. Se preservan los seis modelos `models/mock-v1`.
- Replay REAL: 96 mensajes de 24 provincias y dos semanas (2026/47–48). Estado de streaming: 96 eventos, 0 rechazos. Salida: 288 alertas, 288 puntuadas, 288 IDs únicos, exclusivamente `modo=real`. Kafka contiene esas mismas 288 alertas reales además de las 12 mock anteriores, identificadas por modo. Existe salida HDFS en `/processed/alertas-riesgo/real/stream-real-a08ba63-v1`.
- Dashboard REAL comprobado en navegador: modo y versión correctos, aviso de cobertura parcial, mapa, ranking provincial con scores y gráfica casos/lluvia. La cartografía coincide byte a byte con HDFS y contiene las 24 provincias con códigos/nombres del catálogo. Se eliminó la opción Kafka no implementada; JSONL es la fuente funcional y se observa automáticamente cada 10 segundos.
- MOCK comprobado también con el comando único: `MODELS_READY source=reused verified=6`; 12 alertas mock puntuadas, una fila de ranking y dos gráficos en AppTest. El navegador mostró exclusivamente los resultados mock al cambiar de modo. No se repitió el entrenamiento mock.
- Se corrigió el almacenamiento efectivo de HDFS/Kafka: NameNode, DataNode y logs Kafka usan ahora volúmenes nombrados. El respaldo de los directorios previos está en `_state/storage-before-volumes`; se conservaron los volúmenes originales y recursos ajenos.

## Comandos y pruebas de esta fase

Ejecutados mediante WSL2 y Docker:

- `docker compose config --quiet`; `bash -n infraestructura/pipeline_stage.sh infraestructura/init/raw-data-init.sh infraestructura/migrate_existing_storage.sh`; compilación de sintaxis Python de módulos modificados: OK.
- `docker exec alerta-integrado-dashboard-1 python -m unittest tests.streaming.test_event_state tests.dashboard.test_dashboard_data -v`: seis unitarias, 9,362 s, OK. No se repitió la suite temporal completa anterior ni el entrenamiento mock.
- Extractores con caché por PDF/versión: 378 PDFs verificados, 0 errores de lectura del adaptador; tablas no reconciliadas y gráficos con flags excluidos. Se recortaron puntos de años actuales posteriores a la semana publicada.
- `DATA_MODE=real docker compose up -d --build`: inicialización y preparación automática; modelos reales entrenados, luego recargados por el verificador independiente.
- `docker exec alerta-integrado-kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alertas-riesgo --from-beginning --timeout-ms 10000`: 300 registros leídos; 288 reales puntuados con 288 IDs únicos. El consumidor de diagnóstico termina por timeout acotado; la publicación fue verificada por contenido.
- Auditoría `_validation/audit_real.py` dentro de Docker: esquema de entradas contractual válido; geometría/códigos/nombres y SHA cartográfico HDFS/local coincidentes; 8.688 filas sin duplicados y nulos climáticos preservados. Se observaron dos relaciones fecha de corte/semana en PDFs: una coincide; la discrepante pertenece a una tabla descartada. No se certifica un calendario oficial completo ni disponibilidad histórica.
- AppTest automático al arrancar Streamlit y revisión visual completa del navegador en REAL y MOCK: sin excepciones de aplicación. Se verificaron score, ranking, mapa y serie, no solo HTTP/healthcheck.
- `DATA_MODE=mock docker compose up -d --build` tras detener REAL: código 0; finalizador `DASHBOARD_READY mode=mock`; modelos y resultados existentes reutilizados.

La primera prueba tras migración expuso una carrera HTTP/RPC: el NameNode publicaba HTTP antes de RPC y éste escucha en `namenode`, no en loopback. Se corrigieron los healthchecks de NameNode/DataNode y las dependencias; el arranque posterior alcanzó todos los servicios. El mkdir HDFS se agrupa en una invocación y Spark construye una sola imagen compartida para reducir trabajo al reiniciar.

## Límites vigentes

Open-Meteo y Sentinel-1 no están en los datos proporcionados. Temperatura, humedad y agua estancada permanecen totalmente nulas. Los modelos usan 13 variables de casos/lluvia; las variables contemporáneas ausentes o sin disponibilidad verificable se excluyen. Las medianas se ajustan dentro del entrenamiento y no sustituyen observaciones históricas. REAL es una evaluación retrospectiva con entradas parciales, no cumplimiento completo de fuentes ni operación `as-of`. El recall es limitado; métricas y matrices reales en `outputs/real/model-manifest.json` y en HDFS.

Checkpoints, SQLite, versiones y JSONL están separados por modo; las cabeceras Kafka distinguen la procedencia sin cambiar los JSON contractuales. El outbox y la materialización atómica conservan revisiones por clave lógica. No se declara exactly-once extremo a extremo.

[Informe y métricas](INFORME_INTEGRACION_FINAL.md) · [Ejecución](../README.md)

## Reinicio y cierre de validación

Se ejecutó `DATA_MODE=real docker compose up -d --build` después de detener MOCK: **código 0**, con `DASHBOARD_READY mode=real`. `sources-init`, `batch-init`, `models-init` y replay registraron reutilización; no hubo nuevo entrenamiento ni publicación del replay. Los seis modelos HDFS volvieron a recargarse en otro proceso Spark.

`_validation/validate_restart.py` dentro de Docker pasó: el JSONL real conserva exactamente su SHA-256 previo, 288 alertas únicas/puntuadas; Kafka conserva 300 registros (288 reales + 12 mock), sin aumento tras el cambio de modos. Se preservó el timestamp de entrenamiento `2026-12-14T05:43:16.193160+00:00`. SQLite REAL conserva 96 eventos, 288 filas de outbox y 0 rechazos; MOCK conserva 4 eventos, 12 filas de outbox y 0 rechazos. Ambos outbox tienen 0 publicaciones pendientes. El histórico HDFS mantiene 8.688 filas y su manifiesto validado.

Evidencia serializada: `outputs/real/restart-validation.json`. Todos los servicios persistentes del proyecto quedaron saludables en REAL; los inicializadores finalizaron con código 0. No se borraron volúmenes ni checkpoints. Se mantienen los límites de fuentes incompletas indicados arriba.

Muestra final de `docker stats --no-stream`: siete contenedores persistentes del proyecto, **2,631 GiB de RAM** sobre 7,692 GiB visibles en WSL y 15,49% CPU agregado instantáneo. Durante una muestra del entrenamiento se observaron aproximadamente 4,2 GiB. Los servicios de otros proyectos permanecieron activos.
