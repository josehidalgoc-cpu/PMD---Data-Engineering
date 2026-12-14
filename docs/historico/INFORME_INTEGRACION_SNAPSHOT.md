# Informe de integración — AfterRain

**Actualizado: 14-12-2026, America/Bogota.** El pipeline utiliza ya los datos reales disponibles. El cumplimiento completo de fuentes sigue pendiente: faltan Open-Meteo y Sentinel-1, y la disponibilidad histórica `as-of` no está verificada.

## Ejecución

Desde `_integration/integrado` en WSL2 Ubuntu-24.04:

```bash
DATA_MODE=mock docker compose up -d --build
```

```bash
DATA_MODE=real docker compose up -d --build
```

Abrir [http://localhost:8501](http://localhost:8501). Compose prepara fuentes, batch, modelos, streaming, replay y dashboard automáticamente. El inicializador final espera a que el dashboard haya pasado AppTest y esté saludable. Los perfiles de diagnóstico no son requisitos de despliegue.

## Datos realmente procesados

Se verificaron los SHA-256 de los 378 PDFs del commit `a08ba63` y se reutilizaron los extractores de tablas y gráficos vectoriales de José Luis. Solo entran tablas reconciliadas con totales nacionales y puntos de gráficos calibrados, sin flags de lectura y dentro de la semana publicada. Los acumulados se convierten en incrementos únicamente entre semanas consecutivas comparables; revisiones negativas y huecos permanecen nulos. Se recuperaron 12.276 observaciones de casos entre ambas enfermedades.

HDFS no conserva una segunda copia de los 327,4 MiB raw: se renombraron sus directorios a `/raw/cartografia`, `/raw/chirps` y `/raw/msp`. El origen y el mapa de ubicaciones permanecen en `/raw/upstream/a08ba63/locations.json`; el andamiaje previo se conservó bajo `/raw/_legacy-scaffold/a08ba63`.

El batch reutiliza las funciones Spark upstream y genera `/processed/historico-semanal`, Parquet Snappy particionado por año y semana epidemiológica. Resultado observado: **8.688 filas**, 24 provincias × 362 semanas, 2019-12-29–2026-12-05; **0 duplicados**, 0 semanas con cardinalidad distinta de 24 y 0 valores negativos/no finitos fuera de rango. Se mantuvieron 2.414 nulos de dengue, 2.686 de leptospirosis y 120 de lluvia. Temperatura, humedad y agua estancada tienen 8.688 nulos cada una. La densidad proviene del censo 2022 ya incluido y de las áreas proporcionadas; es una referencia constante, con procedencia secundaria documentada.

Metadatos HDFS: `/processed/_metadata/{ingesta-a08ba63,historico-semanal,validacion_historico,cobertura-real-a08ba63}.json`. La cobertura se presenta por provincia/año y por semana. Las dos relaciones recuperables fecha de corte/semana en PDFs no equivalen a un calendario oficial completo: una coincide y otra corresponde a una tabla de la gaceta 48 que fue descartada por no reconciliar sus totales. Los gráficos se acotan por la semana del documento. No se atribuyen disponibilidades operativas a cabeceras HTTP Last-Modified.

La cartografía leída de HDFS tiene 24 Polygon/MultiPolygon con códigos y nombres del catálogo. Su SHA-256 coincide con el raw proporcionado; el dashboard usa esa copia materializada y simplifica únicamente la visualización.

## Modelos reales y métricas observadas

Se compararon Random Forest y GBT en Spark MLlib, con selección por objetivo 2024 y entrenamiento de ese corte con objetivos anteriores. Se reajustó el ganador con objetivos elegibles hasta 2024; la prueba 2025–2026 quedó separada de la selección. Las medianas se ajustan dentro de cada Pipeline. Los 13 inputs utilizados son rezagos de casos/lluvia y suma de lluvia; las cuatro variables contemporáneas no se utilizan por ausencia o disponibilidad no verificable. No se rellenó el histórico con esas medianas.

| Enfermedad | Horizonte | Ganador | N test | Recall | F1 | ROC-AUC |
|---|---:|---|---:|---:|---:|---:|
| Dengue | 2 | GBT | 1836 | 0.381 | 0.316 | 0.641 |
| Dengue | 3 | GBT | 1836 | 0.352 | 0.305 | 0.641 |
| Dengue | 4 | GBT | 1836 | 0.371 | 0.299 | 0.634 |
| Leptospirosis | 2 | Random Forest | 1946 | 0.193 | 0.274 | 0.706 |
| Leptospirosis | 3 | Random Forest | 1946 | 0.130 | 0.201 | 0.702 |
| Leptospirosis | 4 | Random Forest | 1946 | 0.173 | 0.253 | 0.720 |

Estos son resultados sobre la extracción retrospectiva parcial, con recall limitado; no acreditan desempeño sanitario operativo. Las métricas de ambos candidatos en validación y las matrices de confusión están en `/models/real-a08ba63-v1/manifest.json` y en [la copia local](../outputs/real/model-manifest.json). Los seis PipelineModel fueron recargados desde HDFS por otro proceso Spark: `persistence_verified=true`. Los modelos mock en `models/mock-v1` se conservaron.

## Flujo comprobado

El replay automático leyó 24 provincias de las SE 47 y 48 de 2026 y publicó **96 eventos**. Structured Streaming recibió 96 eventos válidos, sin rechazos, y generó **288 alertas puntuadas**, con 288 IDs únicos, `modo=real` y versión `real-a08ba63-v1`. Se leyeron esas 288 alertas del tópico Kafka `alertas-riesgo`; el tópico conserva además las 12 alertas mock previas, diferenciadas por modo. El JSONL real contiene exclusivamente resultados reales.

Las cabeceras Kafka separan el origen de datos sin alterar los JSON contractuales. Checkpoints HDFS, SQLite, versiones y JSONL son independientes por modo. Un outbox durable conserva publicaciones pendientes y la materialización JSONL reemplaza atómicamente las revisiones por clave lógica. No se afirma exactly-once extremo a extremo.

La salida también existe en `/processed/alertas-riesgo/real/stream-real-a08ba63-v1`. En el navegador se verificó el modo REAL, el aviso de fuentes faltantes, mapa con niveles, ranking con scores y gráfica de casos/lluvia. La opción Kafka no implementada se eliminó; el dashboard lee JSONL y observa cambios automáticamente cada 10 segundos. Esto reemplaza expresamente la evidencia anterior limitada a HTTP y cargador de datos.

## Persistencia y validación

HDFS y Kafka estaban guardando datos en sus capas de contenedor pese a tener volúmenes declarados. Se respaldaron, migraron y reutilizaron los directorios efectivos de NameNode, DataNode y logs Kafka en volúmenes nombrados, sin borrar volúmenes anteriores ni recursos ajenos. El respaldo está en `_state/storage-before-volumes`.

Comprobaciones realizadas: validación Spark del histórico, auditoría cartográfica/esquemas desde Docker, recarga independiente de los seis modelos HDFS, lectura del tópico Kafka, AppTest y revisión visual del dashboard. Las seis pruebas unitarias de estado/dashboard pasaron (9,362 s); la sintaxis Python/Bash y `docker compose config` fueron comprobadas. La prueba de cambio de modos y reinicio se registra en `estado-justin.md`.

Se reutilizaron imágenes Hadoop 3.3.6, Kafka 3.8.0 y Spark 3.5.3/Scala 2.12/Java 17, modelos mock y caché Ivy. Solo se añadió PyMuPDF faltante dentro de una imagen Docker derivada; no hubo instalación global ni nueva descarga de fuentes originales. La construcción Spark se concentra en una imagen compartida para evitar construcciones repetidas por cada servicio.

Pendientes: fuentes Open-Meteo/Sentinel-1, ampliar/verificar la cobertura epidemiológica y la disponibilidad histórica, y formalizar las interfaces propuestas con José Luis. No hay commits ni pushes.

El ciclo REAL → MOCK → REAL se verificó tras detenciones completas, con ambos comandos terminando en código 0. El hash del JSONL real y la fecha de entrenamiento quedaron idénticos; Kafka mantuvo 288 alertas reales + 12 mock, y los estados permanecieron separados sin rechazos ni publicaciones pendientes. Evidencia: [validación de reinicio](../outputs/real/restart-validation.json). El sistema se deja activo en REAL con cobertura parcial explícita.

La muestra final de los siete contenedores del proyecto fue 2,631 GiB de RAM y 15,49% CPU agregado instantáneo; durante entrenamiento se observó aproximadamente 4,2 GiB de RAM. No es un promedio continuo ni incluye la memoria de otras aplicaciones.
