# Contrato de integración v1.0 — Sistema de alerta temprana post-inundación

**Integrantes:** Justin y José Luis  
**Estado:** propuesta técnica para acordar antes de desarrollar; no es una especificación impuesta por el docente.  
**Fuente de requisitos:** Proyecto final: Sistema de alerta temprana de brotes post-inundación (dengue y leptospirosis), secciones 3–5.

## 1. Objetivo y división del trabajo

Predecir brotes de dengue y leptospirosis por provincia y semana epidemiológica, con horizontes de 2, 3 y 4 semanas. Entrenamiento/desarrollo: 2020–2024; prueba temporal: 2025–2026 (hasta el último corte disponible). No se usarán datos simulados como evidencia de desempeño real.

| José Luis — Data Engineering | Justin — ML y aplicación |
|---|---|
| Docker Compose, HDFS, Kafka, Spark | Ingeniería de variables y canal endémico |
| Descarga y extracción de tablas PDF del MSP | Etiquetas de brote y modelos Random Forest / GBT en MLlib |
| Sentinel-1, CHIRPS, Open-Meteo, población y cartografía | Validación temporal y métricas Recall, F1 y AUC |
| Limpieza, normalización e integración batch en Spark | Entrenamiento, persistencia de modelos y predicción |
| Parquet histórico, manifiestos y GeoJSON | Spark Structured Streaming, publicación de alertas y checkpoints |
| Productores Kafka y reproducción histórica | Dashboard de mapa, evolución casos/lluvia y ranking |

Ambos: contrato, pruebas de integración, README, informe APA 7 de 15–20 páginas, video de máximo 10 minutos. Cada uno desarrolla y prueba su módulo sin esperar los resultados del otro.

## 2. Interfaces públicas y configuración

No se requiere una API REST entre integrantes: los contratos públicos son rutas HDFS, tópicos Kafka y un archivo cartográfico. José Luis proporciona las interfaces de entrada; Justin proporciona las alertas de salida. El dashboard puede tener una API interna si Justin la necesita, pero José Luis no depende de ella.

```mermaid
flowchart LR
    F[MSP / Sentinel / CHIRPS / Open-Meteo / INEC] --> J[Jose Luis: ingesta y Spark batch]
    J --> H[HDFS: historico-semanal]
    J --> K[Kafka: casos-reportados y clima]
    J --> G[GeoJSON provincial]
    H --> M[Justin: features y MLlib]
    M --> S[Spark Structured Streaming]
    K --> S
    S --> A[Kafka: alertas-riesgo]
    A --> D[Dashboard]
    H --> D
    G --> D
```

| Variable de entorno | Dentro de Docker (propuesto) | Uso |
|---|---|---|
| `HDFS_URI` | `hdfs://namenode:9000` | Almacenamiento |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Productores y consumidores |
| `SPARK_MASTER` | `spark://spark-master:7077` | Ejecución Spark; local para desarrollo |
| `HISTORICAL_PATH` | `/processed/historico-semanal` | Entrada de entrenamiento |
| `GEOJSON_PATH` | `/raw/cartografia/provincias.geojson` | Mapa provincial |
| `MODELS_PATH` | `/models` | Modelos y metadatos |
| `CHECKPOINT_PATH` | `/processed/_checkpoints/riesgo-v1` | Estado de streaming |
| `TOPIC_CASES` | `casos-reportados` | Entrada Kafka |
| `TOPIC_CLIMATE` | `clima` | Entrada Kafka |
| `TOPIC_ALERTS` | `alertas-riesgo` | Salida Kafka |

Las rutas HDFS de esta tabla se resuelven con `HDFS_URI`; en desarrollo pueden sustituirse por rutas locales `file:///...`. José Luis define los listeners externos para acceso desde el host y los documenta (propuesta: Kafka `localhost:29092`, HDFS NameNode UI `localhost:9870`, Spark master UI `localhost:8080`). No codificar hostnames ni versiones en la lógica del negocio. Fijar una versión común de Spark, Python, Java y el conector Spark-Kafka en el README y las imágenes Docker; no asumir que cualquier versión es compatible.

## 3. Contrato histórico: José Luis → Justin

**URI:** `hdfs://namenode:9000/processed/historico-semanal/`  
**Formato:** Parquet con compresión Snappy. Particiones por `anio` y `semana_epidemiologica` (enteros). Una fila por provincia y semana, clave única `(provincia_id, anio, semana_epidemiologica)`.

```text
/processed/historico-semanal/
  anio=2025/semana_epidemiologica=2/part-....parquet
  anio=2025/semana_epidemiologica=3/part-....parquet
```

### 3.1 Esquema obligatorio

| Campo | Tipo Spark | Nullable | Significado / unidad |
|---|---|---|---|
| `provincia_id` | string | No | Código provincial oficial INEC de dos caracteres; conservar ceros iniciales |
| `provincia` | string | No | Nombre oficial, consistente con GeoJSON |
| `anio` | int | No | Año epidemiológico, no necesariamente año calendario |
| `semana_epidemiologica` | int | No | Semana válida 1–53 según calendario MSP |
| `fecha_inicio_semana` | date | No | Primer día de la semana epidemiológica |
| `fecha_fin_semana` | date | No | Último día de la semana (inclusive) |
| `casos_dengue` | int | Sí | Casos nuevos de dengue durante la semana; no acumulado anual |
| `casos_leptospirosis` | int | Sí | Casos nuevos de leptospirosis durante la semana |
| `lluvia_mm` | double | Sí | Precipitación semanal acumulada, promedio espacial provincial, mm |
| `temperatura_media_c` | double | Sí | Temperatura media semanal, °C |
| `humedad_media_pct` | double | Sí | Humedad relativa media semanal, 0–100 |
| `agua_estancada_pct` | double | Sí | Porcentaje del área provincial con agua estancada/inundación detectada, 0–100 |
| `densidad_poblacional` | double | Sí | Habitantes/km² |
| `fecha_corte` | date | No | Fecha de corte del snapshot de extracción |
| `casos_dengue_disponible_desde` | timestamp | Sí | Momento conocido de disponibilidad del valor de dengue |
| `casos_leptospirosis_disponible_desde` | timestamp | Sí | Momento conocido de disponibilidad del valor de leptospirosis |
| `clima_disponible_desde` | timestamp | Sí | Momento conocido en que están disponibles los valores climáticos y de agua entregados |

Los timestamps se serializan en UTC. Si la disponibilidad original no se puede recuperar, usar `null` y documentar la limitación; no inventar una fecha de publicación histórica. El snapshot consolidado puede contener revisiones posteriores. Si se consiguen múltiples versiones de gacetas, preservar los registros originales y sus fechas de publicación en `/raw` y exportar snapshots reproducibles para evaluación as-of. Una sola versión retrospectiva no demuestra capacidad predictiva operativa sin sesgo de disponibilidad.

### 3.2 Ejemplo de fila (JSON ilustrativo del Parquet, datos ficticios)

```json
{
  "provincia_id": "09",
  "provincia": "Guayas",
  "anio": 2025,
  "semana_epidemiologica": 2,
  "fecha_inicio_semana": "2025-01-05",
  "fecha_fin_semana": "2025-01-11",
  "casos_dengue": 45,
  "casos_leptospirosis": 3,
  "lluvia_mm": 87.5,
  "temperatura_media_c": 28.4,
  "humedad_media_pct": 84.2,
  "agua_estancada_pct": 5.1,
  "densidad_poblacional": 250.0,
  "fecha_corte": "2026-11-30",
  "casos_dengue_disponible_desde": null,
  "casos_leptospirosis_disponible_desde": null,
  "clima_disponible_desde": null
}
```

Lectura esperada por Justin:

```python
import os
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("entrenamiento-riesgo").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
base = os.getenv("HDFS_URI", "hdfs://namenode:9000")
path = os.getenv("HISTORICAL_PATH", "/processed/historico-semanal")
df = spark.read.parquet(path if "://" in path else base + path)
```

### 3.3 Reglas de calidad que José Luis debe cumplir

- Mantener una cuadrícula de las 24 provincias por semana dentro del periodo disponible, aunque algunas mediciones sean nulas. No generar semanas futuras como si fueran observadas. Sin duplicados.
- Usar el calendario epidemiológico del MSP y una tabla de correspondencia fecha/semana; verificarlo antes de producir los datos reales. No usar automáticamente semanas ISO. Las fechas de los ejemplos son ilustrativas. Los rezagos deben cruzar correctamente los cambios de año.
- `0` = cero confirmado; `null` = sin dato, no publicado o no recuperado. Nunca rellenar casos desconocidos o ausencia de observaciones SAR con cero.
- Casos no negativos y enteros; precipitación y densidad no negativas; porcentajes entre 0 y 100. Sin NaN ni infinitos. Si la fuente solo contiene totales acumulados, obtener incrementos únicamente si las series son comparables y documentar revisiones negativas; si no, entregar nulo y reportar la limitación. No distribuir totales provinciales o nacionales entre semanas arbitrariamente.
- CHIRPS: sumar lluvia diaria de la semana y calcular promedio espacial provincial (documentar cobertura y método). Open-Meteo: documentar ubicaciones/muestreo y agregación temporal/espacial. Sentinel-1: documentar umbral, polarización, exclusión de agua permanente, cobertura válida y denominador del porcentaje; si no hay cobertura suficiente, nulo. No usar imágenes futuras para rellenar semanas previas.
- Población/densidad: registrar fuente, año de referencia y área utilizada; no usar proyecciones publicadas después del momento de predicción sin advertirlo.
- Conservar PDF originales, URL, fecha de publicación/descarga, tablas extraídas y fecha de corte. La extracción del PDF del MSP es obligatoria; una base externa no la sustituye sin autorización docente.
- Publicar un manifiesto JSON en `/processed/_metadata/historico-semanal.json` con: `schema_version` (1), `fecha_corte`, `fecha_inicio`, `fecha_fin`, `row_count`, `null_counts` por campo, fuentes y métodos, faltantes por provincia/semana y disponibilidad de versiones históricas. Incluir reporte de validación y evidencia de extracción.

## 4. Contrato de cartografía: José Luis → Justin

**Ruta:** `/raw/cartografia/provincias.geojson`. GeoJSON FeatureCollection, coordenadas longitud/latitud WGS84 (EPSG:4326). Una Feature por provincia, geometría Polygon o MultiPolygon; propiedades mínimas `provincia_id` (string oficial de dos caracteres), `provincia` (string). Los identificadores deben coincidir con el Parquet y Kafka. Verificar las 24 provincias. No unir el mapa por nombres ni modificar códigos. El dashboard puede simplificar geometrías para rendimiento sin cambiar IDs.

## 5. Contrato de eventos Kafka: José Luis → Justin

UTF-8 JSON, un objeto por mensaje, `schema_version: 1`. Key Kafka para ambos tópicos: `provincia_id|anio|semana_epidemiologica` con semana de dos dígitos, ejemplo `09|2025|02`. Se mantiene el mismo esquema de nombres que en Parquet. Las fechas se codifican `YYYY-MM-DD`, timestamps ISO 8601 UTC. `event_id` identifica de manera determinista el tópico, clave y revisión; `revision` comienza en 1, aumenta únicamente ante correcciones. Reintentos deben conservar `event_id` y revisión.

### 5.1 `casos-reportados`

```json
{
  "schema_version": 1,
  "event_id": "casos-reportados|09|2025|02|1",
  "revision": 1,
  "provincia_id": "09",
  "provincia": "Guayas",
  "anio": 2025,
  "semana_epidemiologica": 2,
  "fecha_inicio_semana": "2025-01-05",
  "fecha_fin_semana": "2025-01-11",
  "casos_dengue": 45,
  "casos_leptospirosis": 3,
  "fecha_corte": "2026-11-30",
  "casos_dengue_disponible_desde": null,
  "casos_leptospirosis_disponible_desde": null
}
```

### 5.2 `clima`

```json
{
  "schema_version": 1,
  "event_id": "clima|09|2025|02|1",
  "revision": 1,
  "provincia_id": "09",
  "provincia": "Guayas",
  "anio": 2025,
  "semana_epidemiologica": 2,
  "fecha_inicio_semana": "2025-01-05",
  "fecha_fin_semana": "2025-01-11",
  "lluvia_mm": 87.5,
  "temperatura_media_c": 28.4,
  "humedad_media_pct": 84.2,
  "agua_estancada_pct": 5.1,
  "densidad_poblacional": 250.0,
  "fecha_corte": "2026-11-30",
  "clima_disponible_desde": null
}
```

`clima` agrupa clima, satélite y densidad para evitar un tópico adicional obligatorio. Son instantáneas semanales completas, no parches: todos los campos deben existir, aunque algunos valgan `null`. Los tipos y restricciones son los del Parquet. `schema_version`, `event_id`, `revision` y los campos de clave/fechas son obligatorios y no nulos.

### 5.3 Semántica de reproducción e inferencia

- José Luis reproduce cronológicamente por semana epidemiológica y emite los dos eventos para cada provincia, incluso si faltan mediciones. La fecha simulada y la fecha real de envío Kafka son conceptos diferentes. Velocidad de replay configurable y no dependiente de servicios externos durante la demo.
- Kafka no garantiza orden global entre tópicos. Justin combina por clave, retiene el último registro válido de cada tópico y no predice una fila hasta tener ambos eventos; maneja duplicados, revisiones, eventos tardíos y claves inválidas. Reintentos de publicación no deben duplicar alertas lógicas.
- El estado histórico de al menos cuatro semanas previas debe estar disponible antes de comenzar la inferencia. Justin puede usar las últimas semanas anteriores al comienzo del replay como warm-up, sin leer datos futuros. El historial se actualiza con eventos consumidos, no consultando semanas futuras del Parquet.
- Modo de demo: replay de snapshots por semana; se simula el cierre semanal, no la disponibilidad real de cada fuente. Si hay fechas de publicación históricas verificadas, usar un modo as-of que respete esas fechas y nunca use registros que todavía no existían en el origen de predicción. No presentar la demo retrospectiva como prueba de alertas en tiempo real operativo.
- Si se reanuda con el mismo checkpoint, conservar offsets y estado. Para una nueva demo desde cero, usar un run independiente o reset explícito de offsets/checkpoints y salidas; nunca mezclar modelos o ejecuciones sin identificarlas.

## 6. Responsabilidad de Justin: modelo y features

### 6.1 Entrada y transformación

José Luis entrega observaciones semanales sin etiquetas ni rezagos. Justin es dueño de las features y debe compartir la misma implementación entre batch y streaming:

- Lluvia de las semanas t−1, t−2, t−3, t−4 y suma de esas cuatro semanas. Casos anteriores de cada enfermedad (t−1 a t−4). Temperatura, humedad, agua estancada y densidad disponibles a la fecha de origen t. Si se usa lluvia o casos de t, deben estar disponibles al emitir la predicción.
- Construir rezagos sobre calendario completo; no confundir la fila anterior con la semana anterior si hay huecos. No imputar con datos futuros. Ajustar imputaciones y transformaciones exclusivamente con el periodo de entrenamiento correspondiente.
- Modelar por separado dengue y leptospirosis y por horizonte h = 2, 3, 4 (seis combinaciones). Dos algoritmos por combinación: Random Forest y GBT. Se pueden compartir funciones, no es necesario duplicar el código.
- Objetivo: `y(t,h) = 1` si los casos observados de la enfermedad en la semana t+h superan estrictamente su canal endémico; `0` si no lo superan. Etiqueta nula si no existe observación o umbral válido. Nunca reemplazarla con 0.

### 6.2 Canal endémico y evaluación temporal

El enunciado exige media histórica + 2 desviaciones estándar. Propuesta de implementación reproducible: calcular por provincia, enfermedad y semana epidemiológica usando solo observaciones de años anteriores al año objetivo, con desviación estándar muestral y al menos dos años observados. Para la semana 53, usar la misma semana si hay historia suficiente; en caso contrario, etiqueta no disponible (o una regla alternativa acordada y documentada antes de evaluar). Las primeras semanas/años sin historia suficiente sirven de contexto, no de etiquetas fabricadas. Si se consiguen datos previos a 2020, pueden utilizarse como referencia histórica, sin alterar los periodos de entrenamiento/prueba pedidos.

Para la prueba 2025–2026, congelar inicialmente el canal con observaciones 2020–2024 y nunca usar el propio periodo evaluado para ajustar el umbral o el modelo. Para validación dentro de 2020–2024, utilizar cortes cronológicos y construir umbrales sin mirar años posteriores. Excluir del entrenamiento cualquier ejemplo cuya semana objetivo caiga después de 2024. Utilizar como prueba las semanas objetivo de 2025–2026; documentar si el origen fue a finales de 2024. Selección de modelo, hiperparámetros y umbrales de decisión exclusivamente con validación temporal previa a 2025. No hacer split aleatorio. Después de elegir el modelo, refit con las etiquetas elegibles hasta 2024.

Reportar Recall, F1 y ROC-AUC por enfermedad y horizonte, cantidad de ejemplos positivos/negativos, matriz de confusión y, opcionalmente, PR-AUC. Si una partición solo tiene una clase, reportar AUC no definida en lugar de inventarla. Justificar el recall por el costo de omitir un posible brote y explicar el compromiso con falsas alarmas. Si la leptospirosis tiene cobertura o positivos insuficientes, reportarlo explícitamente y coordinar alternativas con el docente.

### 6.3 Persistencia

Guardar PipelineModel y metadatos en HDFS bajo `/models/<version>/<enfermedad>/h=<horizonte>/`, por ejemplo `/models/v1/dengue/h=2/`. El manifiesto `/models/v1/manifest.json` documenta algoritmo ganador por combinación, schema de features, política de imputación, cortes temporales, umbrales, versión de código y fecha de entrenamiento. Conservar las métricas de los dos algoritmos. El job de streaming carga la versión indicada por `MODEL_VERSION`, no una ruta mutable implícita.

## 7. Contrato de salida de Justin: `alertas-riesgo`

Una predicción por provincia, semana de origen, enfermedad y horizonte, no un evento global. Clave lógica: `provincia_id|anio|semana_epidemiologica|enfermedad|horizonte_semanas|modelo_version|run_id`. Revisiones de los datos de entrada actualizan la predicción con la misma clave y una `revision_alerta` mayor; reintentos conservan la revisión. Los consumidores hacen upsert por clave y se quedan con la revisión más reciente.

```json
{
  "schema_version": 1,
  "alerta_id": "09|2025|02|dengue|2|v1|demo-001",
  "run_id": "demo-001",
  "revision_alerta": 1,
  "provincia_id": "09",
  "provincia": "Guayas",
  "anio": 2025,
  "semana_epidemiologica": 2,
  "fecha_fin_semana": "2025-01-11",
  "enfermedad": "dengue",
  "horizonte_semanas": 2,
  "anio_objetivo": 2025,
  "semana_objetivo": 4,
  "fecha_inicio_semana_objetivo": "2025-01-19",
  "probabilidad_brote": 0.82,
  "nivel_riesgo": "alto",
  "estado": "ok",
  "modelo_version": "v1",
  "revision_casos": 1,
  "revision_clima": 1,
  "fecha_corte": "2026-11-30",
  "modo": "replay_retrospectivo",
  "generado_en": "2026-12-09T19:00:00Z"
}
```

Tipos: strings para IDs, enfermedad, modo, versión, fechas, estado y nivel; enteros para año, semana, horizonte, revisiones y versión de esquema; double para probabilidad. `enfermedad` ∈ {dengue, leptospirosis}; horizonte ∈ {2, 3, 4}; probabilidad en [0, 1] si `estado=ok`. `nivel_riesgo` ∈ {bajo, medio, alto}. Cuando no pueda generarse una predicción por datos insuficientes o modelo no disponible, emitir `estado=datos_insuficientes` o `modelo_no_disponible`, `probabilidad_brote=null`, `nivel_riesgo=null`; no presentar como riesgo bajo. Todos los campos son obligatorios; solamente probabilidad y nivel pueden ser nulos. `generado_en` UTC real de ejecución. `modo` permite distinguir `replay_retrospectivo`, `replay_as_of` y `mock`.

Umbrales provisionales para pruebas de interfaz: bajo < 0.30, medio [0.30, 0.70), alto ≥ 0.70. No son umbrales clínicos validados. Justin fija los definitivos utilizando solo la validación previa al test y guarda ambos cortes por modelo. El score solo se debe interpretar como probabilidad calibrada si se verifica calibración; de lo contrario, mostrarlo como score estimado de riesgo.

El dashboard consume alertas y lee el histórico para las gráficas; utiliza el GeoJSON por `provincia_id`. Debe permitir elegir enfermedad, semana de origen y horizonte. Ranking descendente por score dentro de esos filtros; desempate por ID. No comparar automáticamente scores de modelos distintos como si estuvieran calibrados. Provincias sin predicción: gris/sin datos. Mostrar fecha de corte y distinguir simulación de observación real. Opcionalmente, materializar alertas en `/processed/alertas-riesgo/` (Parquet particionado por año y semana de origen) para consultas y reinicios.

## 8. Desarrollo paralelo y entrega ejecutable

```text
proyecto/
  docker-compose.yml                # José Luis: infraestructura base; integración final ambos
  .env.example                      # José Luis, variables acordadas por ambos
  contratos/                        # ambos: contrato v1, fixtures y esquemas
  infraestructura/                  # José Luis
  ingesta/                          # José Luis: MSP, Sentinel, CHIRPS, clima, población
  procesamiento/batch/              # José Luis: normalización e integración
  productores/                       # José Luis
  ml/                               # Justin: features, etiquetas, entrenamiento, evaluación
  streaming/                        # Justin
  dashboard/                        # Justin
  tests/data/                       # José Luis
  tests/ml/                         # Justin
  docs/                             # ambos
  README.md                         # ambos
```

- José Luis: rama `feature/data-engineering`, prueba con un consumidor Kafka sencillo y lectura Parquet; no necesita ningún modelo de Justin. Puede usar mensajes ficticios para verificar primero infraestructura y después extraer fuentes reales por separado.
- Justin: rama `feature/ml-dashboard`, prueba con Spark local y Parquet sintético con el esquema acordado; usa un Kafka local de prueba y publica mensajes mock de ambos tópicos. Puede usar alertas mock para implementar el dashboard antes de entrenar. No necesita esperar el Compose de José Luis para desarrollar. El mock debe incluir varias provincias, semanas consecutivas, cambios de año, nulos y ejemplos de brote/no brote, no solo la fila de ejemplo. Los fixtures compartidos se guardan en `contratos/fixtures/` y se etiquetan como sintéticos.
- Ambos acuerdan el contrato y fijan versiones de dependencias antes de merge. Cambios incompatibles requieren acuerdo y nueva versión de esquema; evitar renombrar campos unilateralmente.
- Al integrar, Justin cambia rutas/variables de entorno, no su lógica de negocio. José Luis agrega los servicios de Justin al Compose con sus comandos de arranque acordados. Propuesta de comando de entrega: `docker compose up --build` (servicios de inicialización preparan tópicos y HDFS; inferencia espera modelo y servicios saludables). El comando debe funcionar con datos y artefactos preparados o con bootstrap automatizado; documentar claramente la preparación/credenciales externas necesarias para regenerar las fuentes originales, y usar datos procesados disponibles para la demo si Earth Engine requiere acceso personal. No incluir secretos en Git.

## 9. Pruebas de aceptación y evidencias

| Responsable | Prueba / criterio de aceptación |
|---|---|
| José Luis | Compose levanta HDFS, Kafka, Spark; servicios accesibles y saludables |
| José Luis | HDFS contiene `/raw`, `/processed`, `/models`; Parquet se lee con esquema y particiones pactadas |
| José Luis | Extracción de PDF verificable, fechas de corte y reporte de faltantes; mapas de agua en Earth Engine |
| José Luis | Ambos tópicos reproducen eventos válidos con las mismas claves; el consumidor independiente los decodifica |
| Justin | Fixture genera features correctas al cruzar año; no se usa información posterior al origen; nulos no se convierten en casos cero |
| Justin | RF/GBT comparados con validación temporal y métricas por horizonte/enfermedad; se guardan los modelos elegidos |
| Justin | Streaming recibe ambos tópicos en orden distinto, tolera duplicados y reinicios, produce alertas y maneja faltantes |
| Justin | Dashboard muestra mapa, serie casos/lluvia y ranking usando claves y filtros acordados |
| Ambos | Dato de Kafka → Spark → alerta Kafka → dashboard; resultado reproducible en ejecución limpia |

Capturas para informe: José Luis aporta Docker, HDFS, tópicos de entrada y mapa Earth Engine; Justin aporta Spark UI de entrenamiento/streaming, tópico de alertas, métricas y dashboard. Ambos numeran y titulan las figuras según APA 7 y presentan el flujo integrado en el video.

## 10. Riesgos y decisiones que deben confirmar

1. Disponibilidad real de series semanales provinciales, especialmente leptospirosis. Los enlaces del enunciado no garantizan cobertura histórica ni granularidad; comprobar antes de comprometer una evaluación completa.
2. Calendario oficial MSP, cobertura espacial/temporal de Sentinel-1 y criterios de extracción de agua. No fueron verificados externamente al redactar este contrato.
3. La información histórica puede contener revisiones y retrasos; si no se recuperan fechas de publicación, reportar evaluación retrospectiva y no hacer afirmaciones sobre anticipación operativa real.
4. El canal endémico por semana, mínimo de dos años, seis combinaciones predictivas, nombres de campos, tópicos adicionales agrupados, rutas, puertos, umbrales iniciales y reparto de responsabilidades son decisiones de diseño propuestas. Los nombres de los tres tópicos, zonas HDFS, Parquet particionado, periodos temporales y requisitos de modelos/métricas/visualización vienen del enunciado.
5. La carga no necesariamente es idéntica: extracción MSP y satélite pueden ser más costosos que lo previsto. Revisar cobertura temprano y redistribuir tareas puntuales si hace falta, sin modificar interfaces.

**Acuerdo inicial:** José Luis entrega Parquet + dos tópicos JSON + GeoJSON + manifiesto de calidad. Justin entrega modelos + streaming + tópico de alertas + dashboard. Mientras el contrato se mantenga, ambos pueden avanzar con mocks; solo el entrenamiento y la evaluación finales requieren los datos reales.
