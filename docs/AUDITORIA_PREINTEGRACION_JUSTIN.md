# Auditoría independiente de preintegración — módulo Justin

**Fecha:** 11 de diciembre de 2026 (America/Bogota)  
**Alcance:** inspección de solo lectura de ML, Structured Streaming, dashboard, fixtures, configuración, estado Git y entorno Windows/WSL/Docker. No se ejecutó la fase 7 ni se modificó código, contrato, HDFS, Compose o servicios.

## 1. Resumen ejecutivo

**Veredicto: NO APTO PARA INTEGRACIÓN.** Hay una base de trabajo útil en Spark SQL/MLlib, el adaptador de eventos y Streamlit, pero no existe todavía una predicción ejecutable de extremo a extremo: los seis modelos no se guardaron, la inferencia previa produjo 144 alertas con `modelo_no_disponible` y score nulo, Structured Streaming solo llega a emparejar snapshots y no invoca modelos ni publica `alertas-riesgo`, y el dashboard solo lee JSONL/Parquet local.

La lógica de rezagos usa un calendario explícito, conserva `0` y `null` de forma diferente, evita incluir la etiqueta futura en `FEATURE_COLUMNS` y calcula el canal con años anteriores. Eso reduce fuga directa de etiqueta. Aun así, la evaluación es solo retrospectiva: los fixtures no tienen timestamps de disponibilidad y el modo predeterminado acepta rezagos de casos aunque no se sepa cuándo fueron publicados. No hay fundamento para presentar las métricas mock como desempeño, calibración o anticipación operativa. La leptospirosis tiene 6 positivos en validación y 22 en el test mock agregado.

El bloqueo de entrenamiento y el smoke de streaming en Windows no requieren instalar Hadoop para Windows. La ruta observada del guardado de `PipelineModel` termina en `HADOOP_HOME and hadoop.home.dir are unset` al intentar obtener `winutils`; `NativeIO$Windows.access0` es otro síntoma del camino nativo Windows de Hadoop. Linux evita esa llamada Windows, pero el éxito de guardado/checkpoint en Ubuntu no se ha probado. El entorno disponible permite prepararlo sin tocar el HDFS: Ubuntu 24.04.5 tiene Java 17.0.21.1, Hadoop 3.5.0 y Docker Engine/Compose operativos, pero `hadoop` no está en `PATH`, Spark no está en `PATH`, no hay PySpark instalado, pip no existe en Python Ubuntu y no hay Kafka confirmado. Los contenedores/imágenes listados son de otros proyectos y no se reutilizan.

Hay dos límites de procedencia del checkout: `PLAN_CODEX_JUSTIN.md`, exigido como contexto, no existe; y `git ls-files` devuelve cero archivos, mientras todo el árbol aparece como no rastreado. La rama es `feature/ml-dashboard`, pero no hay commit base contra el cual atribuir cambios. El estado y el informe previo dicen que Docker estaba inactivo; eso contradice la comprobación actual desde Ubuntu.

## 2. Alcance, método y límites de evidencia

Se leyeron `AGENTS.md`, `docs/enunciado-original.txt`, `contratos/CONTRATO_INTEGRACION_Justin_Jose_Luis.md`, `docs/estado-justin.md` y `docs/INFORME_PREINTEGRACION_JUSTIN.md`. **No se encontró `PLAN_CODEX_JUSTIN.md` en la raíz ni con `rg --files`.** Se revisaron todos los archivos de trabajo listados por `rg --files`, las fixtures, configuración, pruebas, `.gitignore`, artefactos mock presentes y estado de Git. El árbol contiene 26 archivos Python y fixtures de contrato; el Parquet sintético particionado ocupa 2,001,261 bytes.

Los informes anteriores se trataron como afirmaciones que requerían contraste. Esta auditoría pudo leer los manifiestos mock persistidos y repetir pruebas puras, pero **no** repetir entrenamiento, MLlib, persistencia/recarga, Spark Streaming, AppTest ni Docker build porque PySpark no está instalado en Windows ni Ubuntu. Las métricas que aparecen abajo se identifican como valores del manifiesto local existente, no como ejecución nueva. Se verificó sintaxis Python y parseo JSON/JSONL, pero eso no demuestra corrección de Spark ni del modelo.

## 3. Diagnóstico de Windows, WSL y Docker

### 3.1 Entorno comprobado

Todos los comandos WSL de esta auditoría seleccionaron explícitamente Ubuntu:

```text
wsl -d Ubuntu-24.04 -- bash -lc '...'
```

| Componente | Resultado observado | Lectura para Justin |
|---|---|---|
| WSL | Ubuntu-24.04 en WSL 2; Ubuntu 24.04.5 LTS | Usar `wsl -d Ubuntu-24.04`; no invocar la distro predeterminada `docker-desktop`. |
| Java | OpenJDK 17.0.21.1; `/usr/lib/jvm/java-17-openjdk-amd64` existe | Compatible con Spark 4.3.0 y Hadoop 3.5.0. `JAVA_HOME` no está exportado en la sesión observada. |
| Python Ubuntu | 3.12.3 | Compatible con PySpark 4.3.0 (Python 3.11+); el intérprete del sistema no tiene `pip`. |
| Hadoop | `/opt/hadoop/bin/hadoop version` responde Hadoop 3.5.0; `HADOOP_HOME` vacío y `/opt/hadoop/bin` fuera de `PATH` | Instalación existente, pero no lista para comandos cortos sin configurar el entorno de la sesión. No se inició ni modificó HDFS. |
| HDFS | `jps -lv` solo mostró `Jps` | No se observó NameNode/DataNode activo en esa comprobación; endpoint/estado HDFS no fue probado ni tocado. |
| Spark / PySpark Ubuntu | `spark-submit` no encontrado; `import pyspark` da `ModuleNotFoundError` | No se puede correr la suite Spark desde Ubuntu ahora. |
| Kafka Ubuntu | No se encontró `kafka-server-start.sh` en `PATH` | Broker y conectividad no confirmados. |
| Docker | Cliente y servidor 29.8.1; Compose 5.5.1; servidor reporta Ubuntu 24.04.5 | Docker está operativo desde Ubuntu, contra lo que afirma `docs/estado-justin.md`. |
| Contenedores/imágenes | Tres contenedores activos de bases/ejercicios y un Postgres parado; ninguna imagen Spark, Kafka o Hadoop en el inventario | No se reutilizó ni eliminó recurso ajeno. No hay imágenes adecuadas ya descargadas. |
| Disco | Docker `DockerRootDir=/var/lib/docker`, montado en ext4 `/dev/sdd`; 944 GiB libres en `/` y 488 GiB libres en `D:` | Espacio suficiente. El VHDX físico de la distro no se pudo resolver desde este sandbox; la ruta lógica real de Docker sí quedó comprobada. |
| Memoria | Contexto suministrado: 16 GB host, 7.7 GiB WSL y 2 GiB swap; no se cambió | Evitar una pila de varios nodos y limitar la carga local. |

En Windows, `python` es Python 3.14.3 en `C:\Python314`, pero `import pyspark` falla; `JAVA_HOME` y `SPARK_HOME` tampoco están configurados en esa sesión. El informe previo menciona una distribución Spark en `D:\spark-4.3.0-bin-hadoop3`, que no quedó disponible a ese intérprete durante la auditoría.

### 3.2 Compatibilidad versionada

La documentación oficial consultada para Spark 4.3.0 declara Java 17/21/25, Scala 2.13 y Python 3.11 o superior; PySpark requiere Java 17 o más con `JAVA_HOME`. Su distribución PySpark por defecto usa Hadoop 3.5 o posterior. Hadoop 3.5.0 requiere Java 17 en servidores y admite Java 17/21 como cliente. Así que la combinación ya disponible en Ubuntu —**Java 17 + Python 3.12 + Hadoop 3.5.0 + Spark 4.3.0 / Scala 2.13**— es una combinación razonable para una prueba aislada. Java 25.0.1 mencionado en los documentos previos no es la opción preferida: Spark documenta que Java 25 anterior a 25.0.3 tiene soporte deprecado desde Spark 4.2.0.

Para el conector se debe fijar el artefacto que corresponda al Spark y Scala compilados, no descargar “un conector Kafka” cualquiera: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0`. Spark 4.3.0 y el conector deben compartir la versión de Spark y Scala 2.13. El conector no está instalado en el entorno local. El broker no tiene que compartir la versión del conector; el soporte oficial del origen/sink de Spark parte de Kafka 0.10+, pero hay que verificar el par elegido mediante la integración local y acordar con José Luis el runtime final. A la fecha revisada, Apache publica Kafka 4.4.0 y ofrece `apache/kafka:4.4.0`; es un candidato actual para una prueba controlada, no un acuerdo definitivo del equipo.

Fuentes oficiales: [compatibilidad de Spark 4.3.0](https://spark.apache.org/docs/latest/), [requisitos/paquete PySpark](https://spark.apache.org/docs/latest/api/python/getting_started/install.html), [Hadoop 3.5.0 y Java](https://hadoop.apache.org/docs/r3.5.0/), [imagen oficial Apache Spark](https://hub.docker.com/_/spark), [imagen oficial Apache Kafka](https://hub.docker.com/r/apache/kafka/) y [versiones Kafka](https://kafka.apache.org/downloads/).

### 3.3 Persistencia Windows y error de NativeIO

El artefacto ignorado `models/mock-v1/manifest.json` conserva los seis errores de `PipelineModel.write().save()`. El texto del primer fallo identifica la causa concreta: `HADOOP_HOME and hadoop.home.dir are unset`, desde `Shell.getWinUtilsPath` / `Shell.getSetPermissionCommand`, durante la escritura local del modelo con el `FileOutputCommitter`. Esto no es una incompatibilidad RF/GBT ni un defecto del estimador: es el intento de Hadoop Windows de aplicar operaciones/permisos mediante `winutils` sin que esté configurado Hadoop nativo.

El smoke de lectura de streaming de Windows descrito por el informe previo terminó en `UnsatisfiedLinkError NativeIO$Windows.access0`, al enumerar directorios. Esa llamada corresponde a la implementación nativa Windows de comprobación de acceso. No fue posible reproducirla con el intérprete disponible, que no tiene PySpark. La ejecución Linux no intenta `NativeIO.Windows.access0`; por tanto, se espera que desaparezca ese error específico, **pero no se considera demostrado** que el guardado del pipeline, los checkpoints, el connector o HDFS funcionen hasta ejecutar las pruebas Linux. El registro de escritura que sí existe apunta a la falta de `HADOOP_HOME`/`winutils`, no prueba por sí solo que ambos rastros tengan idéntica excepción.

### 3.4 Docker, imágenes y coste de recursos

Docker corre como Engine Linux accesible desde Ubuntu, no como daemon inactivo en Windows. La ubicación lógica de datos observada es `/var/lib/docker` en el filesystem ext4 de WSL. No se pudo verificar el archivo VHDX de respaldo por restricciones de lectura del registro/ruta privada del host; por eso no se afirma una ruta Windows exacta. Las guías de Docker Desktop sobre `%LOCALAPPDATA%\Docker\wsl` no describen automáticamente este engine instalado en Ubuntu.

Hay imágenes oficiales de Apache disponibles aunque no estén descargadas: `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu`, `apache/kafka:4.4.0` y `apache/hadoop:3.5.0`. La imagen Hadoop oficial es una conveniencia de aproximadamente 759 MB comprimidos y no es necesaria para demostrar Justin en local. El Compose independiente mínimo puede omitir HDFS: Spark local lee el fixture Parquet y persiste en un volumen local; Kafka único en KRaft prueba ambos tópicos; dashboard se conecta al broker. Esto reutiliza el Hadoop 3.5 existente solo cuando haya una prueba HDFS acordada, sin iniciar ni reformatear el HDFS actual. No descargué imágenes: el inventario no tiene las necesarias y el encargo indica documentar las descargas para la fase de corrección.

Presupuesto inicial recomendado sobre los 7.7 GiB visibles en WSL: Kafka KRaft de un nodo con límite de 1.25 GiB; un solo contenedor de Spark en `local[2]`, driver de 2 GiB, 4 particiones shuffle; dashboard 512 MiB; hasta 1.25 GiB para Ubuntu/Docker/kernel y procesos auxiliares. El techo de servicios queda alrededor de 3.75 GiB, manteniendo reserva para el sistema; swap de 2 GiB no debe ser el presupuesto normal. Volúmenes Docker nombrados para checkpoints, estado y datos Kafka; el fixture solo mide ~2 MB. Para el flujo académico no hacen falta un Spark master/worker, HDFS nuevo, ZooKeeper ni un servicio extra de coordinación.

### 3.5 Necesidad del fallback Parquet → PyArrow → JSON → Spark

`read_historical` primero usa el lector Parquet nativo de Spark; solo cae a PyArrow/JSON temporal si está en Windows y el error contiene `NativeIO$Windows.access0` (`ml/riesgo_justin/validation.py:15-38`). Por ello, el fallback es un bypass local del runtime Windows, no un requisito del contrato ni un mecanismo operativo de Linux. El paso materializa todo el conjunto en un Arrow Table, serializa todas las filas a JSON y vuelve a leerlas con Spark; añade memoria, disco y una segunda representación y deja de probar el lector Spark-Parquet real. El fixture de ~2 MB hace que el costo actual sea pequeño, pero el diseño no escala como estrategia general. En Linux/Compose se debe probar Spark leyendo Parquet directamente. La escritura fixture por PyArrow tampoco demuestra persistencia Parquet de Spark.

## 4. Estado real de fases 0–6

| Fase | Estado auditado | Evidencia / pendiente |
|---|---|---|
| 0 — entorno y arquitectura | Parcial | Spark smoke previo descrito en informe, pero no reproducible en runtime actual. No hay lockfile, connector, entorno Ubuntu listo ni Compose de desarrollo. Versiones de Justin y José Luis sin acuerdo. |
| 1 — esquema y fixtures | Implementada para mocks | Esquema histórico de 17 campos y fixtures con 8,640 filas/24 IDs; JSON/JSONL parseables; fixture Parquet ocupa ~2 MB y está particionada. No son datos MSP ni cubren cartografía real. El validador no comprueba cuadrícula completa, calendario, nulos obligatorios ni NaN/Inf. |
| 2 — features, canal y labels | Implementada parcialmente verificable | DataFrame Spark; rezagos por índice calendario, suma estricta de lluvia, casos futuros separados en `y_*`, canal con `avg + 2*stddev_samp` y al menos dos años (`features.py:17-34, 37-96, 99-127, 141-173`). No se pudieron reejecutar pruebas Spark. Disponibilidad histórica ausente; el modo operativo queda indeterminado. |
| 3 — entrenamiento | Parcial, bloqueante | Código compara Random Forest/GBT MLlib, ajusta imputación Pipeline dentro del corte y separa objetivos 2024 / 2025–26 (`training.py:75-83, 107-165`). Artefacto mock conserva 12 resultados comparativos y seis fallos de persistencia; modelo no recargable. Selección de modelo usa un único año de validación (2024). |
| 4 — inferencia batch | Parcial, sin score útil | La inferencia carga `PipelineModel` y arma campos de alerta (`inference.py:27-101`). El artefacto local previo contiene 144 filas para 24×2×3, todas con `modelo_no_disponible`, sin scores/niveles. Es estructura válida de estados, no salida predictiva. |
| 5 — Structured Streaming | Esqueleto parcial | `readStream` Kafka para casos/clima o JSONL, unión y checkpoint configurados (`streaming/job.py:47-65`). El `foreachBatch` aplica eventos, escribe rechazos y snapshots (`job.py:15-34`). No construye features, no carga modelo, no emite alertas, no tiene Kafka sink ni prueba de recuperación. El outbox solo tiene tabla/método no invocados (`state.py:31-32, 90-93`). |
| 6 — dashboard | Parcial | Streamlit lee JSONL, Parquet local y GeoJSON; filtros, ranking y series existen (`dashboard/app.py:31-110`). Fuente Kafka declara no disponible; no hay refresh automático. GeoJSON mock tiene 24 IDs pero todas las geometrías son `null`; el mapa no está validado visualmente. |

## 5. Matriz de cumplimiento del enunciado

| Requisito académico | Resultado | Evidencia y brecha |
|---|---|---|
| Provincia × semana epidemiológica, series oficiales 2020–24 y prueba 2025–26 | **Pendiente** | Solo fixtures deterministas inventados; calendario marcado `MOCK_NO_OFICIAL`, no MSP. |
| HDFS `/raw`, `/processed`, `/models`; Parquet particionado; Compose ejecutable con un comando | **Pendiente / responsabilidad compartida** | No existe `docker-compose.yml` en este árbol. Solo fixture Parquet local; modelos no se guardan. HDFS real no probado. |
| Tópicos `casos-reportados`, `clima`, `alertas-riesgo` y reproducción | **Parcial / pendiente** | Fuentes Kafka de entrada están codificadas, sin broker/conector local ni validación real de Kafka key; no hay publicación al tópico de salida. |
| Features mínimas de lluvia, Sentinel, temperatura/humedad, casos rezagados y población | **Parcial** | Variables nombradas están en vector Spark. Cuatro features climáticas son todo-null en el manifiesto porque fixtures carecen de disponibilidad; por eso el entrenamiento mock excluyó temperatura, humedad, agua estancada y densidad. La lluvia S1/Sentinel no es fuente real. |
| Definición de brote y comparación RF/GBT en Spark MLlib | **Código implementado en mock** | Etiqueta es estrictamente casos `>` canal; Spark MLlib RF/GBT. No hay series MSP; los seis `N` y scores no son evidencia. |
| Validación temporal | **Parcial** | No split aleatorio; valida objetivo 2024 y prueba objetivos 2025–26. Solo un año de selección; no demuestra as-of ni comparación estable entre folds. |
| Recall, F1, AUC y justificación sanitaria | **Parcial** | Se calculan métricas y matrices; el recall bajo en mocks y escasez de leptospirosis requieren reportarse. Justificación cualitativa en contrato, no validación del umbral. |
| Dashboard mapa, casos/lluvia y ranking | **Parcial** | Ranking/serie/local UI implementados; mapa sin polígonos y actualización Kafka ausente. |
| Demo flujo Kafka → Spark → alerta → dashboard | **No cumplido** | Ninguna ejecución integral disponible. |

## 6. Matriz de cumplimiento del contrato v1.0

El contrato está marcado como propuesta. Esta comparación detecta diferencias de implementación; **no recomienda modificar el contrato unilateralmente**.

| Interface/campo | Contrato | Código observado | Evaluación |
|---|---|---|---|
| Histórico Parquet | 17 campos tipados, semanas del calendario MSP, clave provincial semanal y particiones `anio`/`semana_epidemiologica` | `HISTORICAL_SCHEMA` refleja los 17 campos. Fixture local está particionada con esos dos campos. Lector acepta ruta local; ruta HDFS real no se comprobó. | Esquema base coincide; calidad y ruta compartida no probadas. |
| Clave/fila histórica | `provincia_id`, año epidemiológico, semana 1–53; semana oficial MSP; cuadrícula de 24 provincias | `validate_historical` detecta IDs de largo distinto, semana fuera de rango, duplicados y algunos rangos. No valida código oficial, calendario/fechas, cuadrícula completa por semana, nulos requeridos ni NaN/Inf (`validation.py:41-82`). Joins internos descartan semanas no presentes en calendario. | Parcial; puede aceptar o perder registros sin error. |
| Nulo vs cero | `0` confirmado ≠ `null`; sin imputación cero | Las features y labels preservan nulos y suman lluvia solo si los 4 rezagos existen. No se observó sustitución explícita de casos desconocidos por cero. | Alineado en código inspeccionado. |
| Disponibilidad y corte | Timestamps UTC fieles, nulos cuando fuente no los ofrece; no alegar `as-of` | Fechas/timestamps del mock nulos. `as_of` los filtra; el canal usa valores históricos sin disponibilidad y el entrenamiento registrado es `retrospectivo`. | No operativo ni as-of demostrable; caveat metodológico alto. |
| Rutas HDFS/modelos | `/processed/historico-semanal`, `/models/<versión>/<enfermedad>/h=<h>` | Entrenamiento escribe con `pathlib.Path(output_path)` a una ruta local; el CLI no demuestra escritura/lectura HDFS. `HDFS_URI` no convierte esa ruta local en HDFS. | Brecha de despliegue; fijar ruta con José Luis. |
| Kafka de entrada | JSON UTF-8, `schema_version=1`, `event_id`, revisión y key Kafka `provincia_id|anio|semana` | `EventStore` comprueba topic/schema/key en el payload y algunos campos requeridos. Kafka query descarta columna `key` y el parser no valida tipos, nulls, rangos o fecha inter-topic (`job.py:49-55`, `state.py:39-54`). | Parcial; no se valida la clave real de Kafka ni el esquema semántico completo. |
| Pairing/revisiones | Emparejar por clave; últimos eventos válidos; tolerar duplicados y revisiones | SQLite hace upsert por tema/provincia/año/semana, ignora revisión más vieja y rechaza conflicto igual. Prueba unitaria pura aprobada. No valida que ambas mitades compartan fechas/nombre ni política para evento tardío. | Parcial para pairing local, no para flujo Spark/Kafka durable. |
| Kafka salida `alertas-riesgo` | Alerta por provincia/origen/enfermedad/horizonte; revision_alerta creciente y upsert lógico | Esquema y alerta batch de 23 campos coinciden nominalmente, pero la revisión es fija en 1 y no existe productor Kafka de salida. | Estructura batch parcialmente alineada; contrato funcional pendiente. |
| Umbrales y score | Score como riesgo estimado salvo calibración; umbrales finales elegidos en validación | `0.30/0.70` guardados como provisionales/no calibrados; dashboard advierte scores experimentales. Clasificador conserva umbral binario predeterminado y no documenta calibración. | No promocionar a probabilidad calibrada ni nivel clínico. |
| GeoJSON | WGS84, 24 `Polygon`/`MultiPolygon`, IDs oficiales concordantes | Fixture incluye 24 IDs y `geometry:null`; la app solo prueba si la geometría es truthy antes de dibujar y no valida tipos/CRS/IDs completos (`app.py:61-82`). | Incompleto; mapa real no probado. |
| Variables de entorno | `HISTORICAL_PATH`, `GEOJSON_PATH`, `MODELS_PATH`, `CHECKPOINT_PATH`, tópicos y bootstrap | `.env.example` propone parte de estos nombres. Dashboard usa `HISTORICAL_PATH_LOCAL` y `GEOJSON_PATH_LOCAL`; no se consume HDFS ni alertas Kafka. Defaults de modelo (`mock-v0` vs artefacto `mock-v1`) tampoco son el mismo run. | Configuración de desarrollo; acordar y probar resolución al integrar. |

## 7. Auditoría técnica de ML

### Aspectos correctos o prudentes

- Se usan DataFrames/Spark SQL y Spark MLlib; no se sustituye el modelo por scikit-learn.
- Los rezagos se localizan por índice de semanas consecutivas y fecha de calendario; el código rechaza hueco de 7 días y evita tomar simplemente la fila previa (`features.py:17-34, 50-68`). La prueba fuente incluye cambio de año y semana 53, aunque no se pudo ejecutar aquí.
- `FEATURE_COLUMNS` contiene lluvia t−1…t−4 y su suma, casos de ambas enfermedades t−1…t−4 y clima/población de t; no contiene etiqueta futura ni caso contemporáneo (`features.py:8-14, 92-96`).
- Las etiquetas enlazan target `t+h`, son `1` solo cuando superan el canal, `0` en igualdad/no brote y `null` si falta el objetivo o canal (`features.py:141-173`). El historial del canal es de años anteriores; para objetivos 2025+ se congela 2020–24 (`features.py:99-127`).
- Imputación por mediana está dentro del `Pipeline` y se ajusta con las filas del corte de entrenamiento (`training.py:75-83, 123-127`).
- Test usa años objetivo 2025–26 y no selecciona modelo; RF/GBT se comparan con Recall/F1/AUC y matriz (`training.py:138-164`).

### Problemas metodológicos y límites de mocks

1. **Disponibilidad temporal sin prueba:** `retrospectivo` es el modo usado en el manifiesto. En ese modo los lags de lluvia y casos no aplican el filtro `disponible_desde <= fecha_origen`; solo `as_of` lo hace (`features.py:69-78`). Como las fechas de disponibilidad del fixture son nulas, el modo `as_of` deja esos lags sin valor y el etiquetado de entrenamiento no tiene etiquetas elegibles. El modelo mock retrospectivo sí usa casos/lluvia rezagados aunque no puede probar que ya fueran publicados en la fecha de origen. El timestamp de corte de la fila no equivale a disponibilidad histórica por observación.
2. **Canal revisado retrospectivamente:** el canal compara por provincia/semana con todos los casos de años previos disponibles, sin aplicar `casos_*_disponible_desde` al baseline. Es la fórmula del contrato para un dataset congelado, pero una evaluación as-of con series revisadas requiere snapshots o disponibilidad de cada dato histórico, no solo del caso objetivo.
3. **Un fold de validación:** el ganador se elige en objetivo 2024 solamente. Hay riesgo de selección inestable por temporada/año; el contrato propone cortes temporales y pide umbrales basados en validación, pero un solo fold deja alta varianza. Agregar walk-forward (por ejemplo 2023 y 2024) sin mirar el test 2025–26.
4. **Fallback de selección:** si ninguno de los dos modelos cumple precisión ≥0.20 y tasa positiva <0.95, igualmente elige por Recall/F1/AUC (`training.py:129-136`). Está documentado en el manifiesto, pero no satisface el filtro y no debe presentarse como criterio cumplido. Dengue/h=2 en la validación mock tuvo precisión RF 0.087 y GBT 0.076; ambos quedan inelegibles. Informar “sin candidato aceptable” o justificar un criterio acordado en vez de ocultar el fallback.
5. **Desbalance extremo/mock:** en validación mock hay 6 positivos de 1,200 para leptospirosis; en test mock hay 22 de 2,328 por horizonte. Las métricas de test de leptospirosis del manifiesto son Recall/F1 cero para los seis registros algoritmo/horizonte. AUC numérica de una partición con dos clases no soluciona su escaso soporte. No hay pesos de clase ni estudio de sensibilidad; cualquier balanceo/umbral se debe definir solo con folds mock de entrenamiento/validación y luego confirmar con datos reales, nunca optimizar para maquillar métricas.
6. **Umbrales no justificados/calibrados:** RF/GBT usan decisión binaria de Spark y `0.30/0.70` solo mapean score a nivel. No existe calibración; la interfaz correctamente aclara que son scores experimentales. No etiquetar `probabilidad_brote` como probabilidad calibrada ni como umbral de intervención.
7. **Features climáticas anuladas por el fixture:** las cuatro columnas actuales de clima/Sentinel/población son todo-null en disponibilidad; `selected` las excluye. El mock modelado no demuestra la contribución de las features mínimas del proyecto. Esto es principalmente limitación del mock/disponibilidad, no evidencia de que esas variables no sirvan.
8. **Calendario:** el generador usa domingos/Gregoriano y declara `MOCK_NO_OFICIAL`; la lógica respeta la tabla explícita y cruza año, pero no se ha verificado el calendario MSP. La semana 53 necesita regla de canal acordada (misma semana con historia suficiente, si no label null); el código actual deja canal null si no alcanza dos años, una regla razonable del contrato.

**Dictamen de fuga:** no encontré fuga directa de `y(t,h)` en las columnas de entrada ni inclusión de filas objetivo >2023 en el fit de validación o >2024 en el fit de test. El particionado por año objetivo es cronológico. Sí existe un límite serio para afirmaciones operativas: modo retrospectivo no respeta disponibilidad de los predictores y el canal no modela revisiones as-of. Son cuestiones distintas de la fuga directa etiqueta→vector.

## 8. Auditoría de Structured Streaming

Implementado: fuentes Kafka de dos tópicos o JSONL, unión de filas, `foreachBatch`, checkpoint Spark; validación básica del payload, IDs deterministas, pairing por provincia/año/semana, últimas revisiones y tabla SQLite (`job.py:47-65`, `state.py:16-88`). Tres pruebas unitarias de SQLite pasaron en esta auditoría.

No implementado: uso de las keys Kafka (se descartan en el `select`), verificación completa de esquemas/tipos/nulls/rangos/fechas, política de ventana para eventos tardíos, warm-up desde cuatro semanas anteriores, stateful features comunes con batch, carga/inferencia de modelo, publicación de alerta, revisiones monotónicas de alerta y recepción por dashboard. `startingOffsets=earliest` solo define arranque Kafka; no implementa warm-up epidemiológico.

La frontera de recuperación tiene un defecto demostrable por inspección: `EventStore.apply` confirma cada fila SQLite; después `foreachBatch` anexa snapshots a JSONL y Spark confirma offset/checkpoint al completar el batch. Si cae el proceso tras confirmar SQLite y antes del append, el retry ve los eventos como duplicados y no devuelve el pairing, por lo que el snapshot puede perderse. La escritura de salida append tampoco es transaccional con el checkpoint. Por eso checkpoint + SQLite **no** prueban idempotencia extremo a extremo. `record_outbox` no se usa, de modo que la tabla outbox actual no cierra esa ventana.

SQLite no es automáticamente sobreingeniería para el demo: un único driver local que combina dos topics, retiene revisiones y necesita pruebas de restart puede usar un pequeño estado SQLite. Sí es una implementación más compleja de lo que hoy entrega, porque combina checkpoint Spark, DB WAL, tablas `events/current/rejects/outbox` y JSONL. Mantendría solo la pieza necesaria: o (1) outbox implementado y ensayado como unidad de publicación retryable, o (2) Spark state/checkpoint y Kafka sink con clave lógica/revisión para upsert idempotente del consumidor. No mantener una tabla outbox sin lector/publicador. No declarar exactly-once.

## 9. Auditoría del dashboard

- Lee alertas de archivo JSONL, historial Parquet mediante PyArrow/pandas y GeoJSON local; no lee directamente Kafka, HDFS ni un endpoint (`dashboard/app.py:35-43, 61-63, 92-95`).
- El menú Kafka solo presenta error de “no disponible”. El JSONL de alertas se vuelve a leer cuando Streamlit reejecuta la app, pero no hay timer/consumer que actualice la vista automáticamente al llegar una alerta.
- El ranking filtra scores nulos y desempata por código provincial; los filtros incluyen run, versión, enfermedad, origen y horizonte (`dashboard/data.py:19-41`).
- La gráfica muestra casos y lluvia como historia retrospectiva hasta el año de origen y advierte que los valores posteriores pueden no haber estado disponibles al emitir. El mapa sin geometrías muestra advertencia en vez de inventar límites. Es una decisión prudente.
- El mock GeoJSON actual no permite probar render del mapa. Crear en corrección una FeatureCollection de 24 polígonos rectangulares sintéticos WGS84, con IDs de prueba iguales a las fixtures, `Polygon` simple cerrado (4 vértices más cierre), en una cuadrícula ficticia. Marcar cada artefacto como `mock`; verificar join por `properties.provincia_id`, 24 features, geometría visible y gris para provincia sin score. No presentarlo como mapa de Ecuador.
- El Dockerfile/dashboard no se construyó ni levantó. `GEOJSON_PATH_LOCAL`/`HISTORICAL_PATH_LOCAL` son rutas auxiliares distintas a las variables propuestas de HDFS, y deben quedar explícitas; no permitir que un error de Kafka vuelva a usar alertas mock silenciosamente.

## 10. Hallazgos y corrección recomendada

| ID / severidad | Hallazgo y evidencia | Impacto | Corrección posterior recomendada |
|---|---|---|---|
| A-01 **Crítico** | Ningún `PipelineModel` persistido; manifiesto mock registra 6 fallos, cada ruta `selected.path=null`. `training.py:156-165`; error Windows `HADOOP_HOME ... unset`; inferencia produce `modelo_no_disponible`. | No hay score batch ni modelo que cargar en streaming; integración predictiva bloqueada. | Ejecutar en Spark/Linux con filesystem local temporal; guardar, cerrar Spark, abrir nueva sesión, `PipelineModel.load`, puntuar lote control fixture y comprobar manifiesto/schema. Luego acordar si el destino final será HDFS o volumen de dev. |
| A-02 **Alto** | Entrenamiento retrospectivo usa casos/lluvia rezagados aunque availability sea null; baseline del canal también ignora disponibilidad (`features.py:69-78, 108-125`). | Métricas no prueban que los predictores y canal existieran al origen; posible sesgo temporal por retraso/revisión. | Mantener modo `as_of` bloqueado hasta timestamps históricos verificables; al tenerlos, filtrar predictores y baseline con disponibilidad y testear cada lag contra timestamp. Reportar por separado retrospectivo y as-of. |
| A-03 **Alto** | El streaming solo produce snapshots locales y no usa modelo ni Kafka sink (`job.py:15-34, 47-65`). | Criterio de aceptación Kafka→Spark→alerta no está implementado. | Completar la etapa E del plan con modelos versionados, warm-up y sink `alertas-riesgo`; validar local con broker aislado. |
| A-04 **Alto** | Commit SQLite y append JSONL no son atómicos; la repetición puede perder un pairing tras caída intermedia. Outbox existe sin publicador (`state.py:31-34, 79-93`). | Checkpoint reiniciable no equivale a salida durable ni exactly-once. | Diseñar una única frontera de escritura/retry, registrar batch_id/output logical key, probar crash antes/después de commit y publicar con revisión/upsert; eliminar o completar outbox. |
| A-05 **Alto** | No se puede reproducir la suite Spark aquí: PySpark falta en Windows y Ubuntu, Spark no está instalado en Ubuntu, pip no está instalado. Docker no tiene imágenes Spark/Kafka. | 14 pruebas de Spark/ML no reciben verificación independiente; los informes 19/19 no se revalidaron. | Ejecutar suite completa desde imagen oficial/Compose aislado, sin tocar Hadoop. No instalar componentes globales. |
| A-06 **Alto** | Selección de modelo de un año (2024), baja prevalencia mock, fallback elige aun si ningún modelo supera el criterio de precisión. | Ganador inestable; resultado de leptospirosis no informativo; Recall no demuestra efectividad. | Walk-forward de 2023/24; soporte mínimo acordado y reporte no-evaluable; cualquier ponderación/umbral solo se fija en validación, luego test bloqueado. |
| A-07 **Medio** | Evento Kafka `key` se descarta y el validador acepta campos presentes con tipos/rangos inconsistentes o nulls (`job.py:49-55`, `state.py:39-54`). | Un mensaje con key Kafka equivocada o JSON semánticamente inválido puede emparejarse. | Llevar `key` hasta `EventStore`; validar exactamente la clave, types, nulos permitidos/rangos, fechas y valores comunes al juntar eventos. |
| A-08 **Medio** | `validate_historical` no comprueba cuadrícula 24×semana, calendario, fechas obligatorias, NaN/Inf ni que cada fila encuentre calendario (`validation.py:41-82`). | Entrenamiento puede descartar observaciones con `inner join` sin error o aceptar histórico incumplido. | Agregar verificaciones de cobertura/calendario y finitud en una etapa futura; fallar antes de generar features cuando haya claves externas al calendario. |
| A-09 **Medio** | Dashboard es local/file-based y no actualiza por Kafka; geo fixture carece de geometría (`app.py:35-43,61-82`). | No satisface recepción en vivo ni entrega visual del mapa. | Implementar lectura explícita de `alertas-riesgo` con refresh corto o una proyección de salida versionada, y usar 24 polígonos sintéticos cerrados para smoke. |
| A-10 **Medio** | Incompatibilidad operacional documentada como Docker inactivo; `PLAN_CODEX_JUSTIN.md` falta y no hay archivos Git rastreados/commit base. | Los informes de estado no representan el entorno actual y la atribución de cambios no se puede comprobar. | Reconciliar documentación de entorno en la fase de corrección; obtener plan faltante antes de afirmar cumplimiento de sus criterios. Mantener restricciones sobre alcance. |
| A-11 **Bajo** | Fallback PyArrow→JSON carga y vuelve a serializar todo; extras de dashboard no fijadas y sin lockfile. | Dependencias/reproducción poco controlables; bypass no ejercita el lector Spark-Parquet. | En Linux usar Parquet nativo; congelar solo dependencias efectivamente usadas en imagen de dev. Evitar fallback fuera del caso de Windows que lo motivó. |

## 11. Pruebas independientes y resultados reales

### Aprobadas en esta auditoría

- ` $env:TEMP='D:\sistema-alerta-brotes-justin'; $env:TMP='D:\sistema-alerta-brotes-justin'; python -B -m unittest tests.streaming.test_event_state tests.dashboard.test_dashboard_data -v`: **5 tests OK** (3 SQLite puro, 2 ranking/filtros dashboard puro). No ejecuta Spark ni la aplicación Streamlit.
- `python -B -c "import ast,json,pathlib; files=[p for p in pathlib.Path('.').rglob('*.py') if '.git' not in p.parts and '__pycache__' not in p.parts]; [ast.parse(p.read_text(encoding='utf-8'), filename=str(p)) for p in files]; js=list(pathlib.Path('contratos/fixtures').rglob('*.json'))+list(pathlib.Path('contratos/fixtures').rglob('*.jsonl'))+list(pathlib.Path('contratos/fixtures').rglob('*.geojson')); [([json.loads(line) for line in p.read_text(encoding='utf-8').splitlines() if line.strip()] if p.suffix=='.jsonl' else json.loads(p.read_text(encoding='utf-8'))) for p in js]; print(f'AST_OK={len(files)}; JSON_OK={len(js)}')"`: **AST_OK=26; JSON_OK=9**.
- `wsl -d Ubuntu-24.04 -- bash -lc '... /opt/hadoop/bin/hadoop version ...'`: **Hadoop 3.5.0**. También se leyeron `docker version`, `docker compose version`, `docker info`, `docker ps`, `docker images` y `df`; no se inició/alteró servicio.

### No ejecutadas o bloqueadas

- Suite Spark existente (`unittest discover -s tests -t . -v`, 19 pruebas según estructura): bloqueada por `ModuleNotFoundError: pyspark` en Python Windows/Ubuntu. Se ejecutó el subconjunto puro de 5 pruebas, no se afirmaron las 19/19.
- Features, canal, etiquetas, contrato Spark-Parquet, entrenamiento, persistencia/recarga PipelineModel, inferencia batch y AppTest: bloqueados por ausencia PySpark en runtimes disponibles y PyArrow/Streamlit no comprobados en el contenedor. Requieren imagen/dependencias aisladas; no se descargó imagen.
- Smoke Spark file-source: el informe previo registra fallo `NativeIO$Windows.access0`, pero no reproducible en el runtime de esta auditoría, que no tiene PySpark.
- Kafka, connector, publicación, recuperación/checkpoint y dashboard funcional con geometría: no ejecutados; no hay broker, connector o imágenes requeridas.
- Docker build/Compose, integración HDFS y `hdfs://localhost:9000`: no ejecutados. HDFS no se inició, reformateó ni inspeccionó con operaciones de escritura.
- Métricas/manifest local: **lectura de artefacto existente, no entrenamiento nuevo**. El manifiesto dice `mock=true`, seis persistencias fallidas y las cuatro features climáticas excluidas; el JSONL existente tiene 144 líneas. `docs/estado-justin.md` informa 19/19 pruebas históricas, pero esta auditoría no pudo verificarlas.

## 12. Dependencias pendientes de José Luis y bloqueos de integración

- Parquet histórico real, manifiesto de calidad, cuadrícula, fuentes MSP, fechas de corte/disponibilidad y revisiones verificables.
- Calendario epidemiológico oficial, correspondencia año/semana/fechas y regla de semana 53 confirmada.
- Tópicos `casos-reportados` y `clima`, keys reales, payloads y revisiones; bootstrap/listener que funcionen desde Compose local.
- GeoJSON WGS84 oficial de 24 provincias con IDs string concordantes.
- Decisión conjunta de versiones y rutas, destino de `/models`, política de checkpoints/run/replay, semántica de revisiones de alerta y disponibilidad del histórico de warm-up.
- Docker en Ubuntu funciona, pero para la prueba faltan imágenes oficial Spark/Kafka/connector descargado; Hadoop local está instalado, pero HDFS no se confirmó activo. No bloquear el desarrollo de Justin esperando el Compose compartido: el plan usa un Compose paralelo sin editar el compartido ni tocar HDFS.

## 13. Veredicto de preparación

**No integrar aún como flujo funcional ni afirmar que el módulo genera alertas predictivas.** Puede integrarse como prototipo de interfaz/código bajo advertencia de que las salidas son estados mock y que no hay scores. Para pasar a “apto para integración local” son bloqueantes A-01 a A-05: entorno reproducible, persistencia y recarga, score batch real sobre mock, pipeline streaming que publique alertas y pruebas locales de recuperación. Para “apto con datos reales” también son bloqueantes A-02, calendario/fixtures de José Luis, cartografía válida, evaluación con cobertura suficiente y revisión de contrato por ambos.

La secuencia ejecutable propuesta está en [PLAN_CORRECCIONES_JUSTIN.md](PLAN_CORRECCIONES_JUSTIN.md). No se hizo la fase 7.

## 14. Referencias de código y documentación externa

- Features/labels: `ml/riesgo_justin/features.py:8-14,17-34,37-96,99-127,141-177`.
- Entrenamiento/selección/métricas/persistencia: `ml/riesgo_justin/training.py:51-83,86-96,107-182`.
- Inferencia y salida batch: `ml/riesgo_justin/inference.py:21-101`.
- Validación y fallback: `ml/riesgo_justin/validation.py:15-82`.
- Streaming y estado SQLite: `streaming/job.py:15-65`, `streaming/state.py:16-95`.
- Dashboard: `dashboard/app.py:31-110`, `dashboard/data.py:8-41`.
- Esquemas: `ml/riesgo_justin/schemas.py:1-89`.
- Fuentes externas: [Spark 4.3.0](https://spark.apache.org/docs/latest/), [PySpark 4.3.0 install](https://spark.apache.org/docs/latest/api/python/getting_started/install.html), [Hadoop 3.5.0](https://hadoop.apache.org/docs/r3.5.0/), [NativeIO Hadoop 3.5](https://hadoop.apache.org/docs/current/hadoop-project-dist/hadoop-common/build/source/hadoop-common-project/hadoop-common/target/api/org/apache/hadoop/io/nativeio/NativeIO.Windows.html), [Native libraries Hadoop](https://hadoop.apache.org/docs/current3/hadoop-project-dist/hadoop-common/NativeLibraries.html), [Spark official image](https://hub.docker.com/_/spark), [Kafka official image](https://hub.docker.com/r/apache/kafka/), [Kafka releases](https://kafka.apache.org/downloads/), [Docker WSL storage](https://docs.docker.com/desktop/features/wsl/).
