# Informe de integración oficial · AfterRain

Fecha: 14-12-2026, America/Bogota. Fuente única: repositorio oficial de José Luis; base a08ba63240569820422616c768e1f84b8f832984. Rama feature/afterrain-integracion. Se preservaron todos los datos publicados y los repositorios fuente.

## Traslado y recuperación de fuentes

La integración anterior partió de 4432f24 y recuperó parcialmente a08ba63: su inicializador HDFS solo enumeraba cartografía, CHIRPS y MSP. Esa limitación del snapshot se reportó incorrectamente como ausencia de Open-Meteo y Sentinel-1 en el remoto. El checkout oficial contiene los seis grupos de fuentes. Se auditó el árbol completo: 393 archivos raw, sin punteros LFS, incluyendo los 378 PDF verificados por SHA-256. No se descargaron nuevamente datos externos.

Los CSV originales de MSP y sus tablas extraídas se conservan sin cambios. El pipeline integrado regenera una serie curada desde PDF, admite únicamente tablas reconciliadas y gráficos calibrados sin flags y acotados a la semana publicada, y conserva huecos y revisiones negativas como nulos. Se corrigió una selección errónea de columna Total que dependía del ancho de los dígitos. La extracción actual conserva 12.323 observaciones de casos (6.321 dengue y 6.002 leptospirosis). No sustituye silenciosamente los originales: los derivados se escriben en /processed/_sources.

Open-Meteo aporta 61.488 filas diarias para 24 provincias, del 2019-12-01 al 2026-12-05, sin nulos climáticos y sin duplicados. Un punto en la capital por provincia no equivale a una media espacial provincial. Sentinel-1 contiene 8.688 filas, 7.378 valores y 1.310 nulos; los observados tienen cobertura >=60%. El denominador es área observada elegible, distinto del área provincial total. Población: 24 referencias de Censo 2022 de procedencia secundaria explícita y densidad constante. Métodos y unidades se documentan en la adenda y en evidencias/fuentes-repositorio.json.

## Histórico y calidad

Histórico: 8688 filas, 24 provincias x 362 semanas, 2019-12-29–2026-12-05. Validación Spark: 0 duplicados, 0 semanas con cardinalidad incorrecta, 0 negativos/rangos inválidos/NaN/infinito. Nulos: dengue 2.367; leptospirosis 2.686; lluvia 120; temperatura 0; humedad 0; SAR 1.310; densidad 0. Las tres disponibilidades históricas permanecen nulas en todas las filas.

Versión: `0ba66f26d054-bd60344f`. Parquet Snappy particionado por año y semana en `/processed/historico-semanal-versiones/0ba66f26d054-bd60344f`, y ruta contractual activa `/processed/historico-semanal`. El histórico anterior está preservado como `legacy-before-official`. Los metadatos HDFS y sus copias publicables incluyen calidad, cobertura provincial/anual/semanal y procedencia. `complete_inputs=true` indica presencia de grupos de fuentes, no cumplimiento del porcentaje SAR provincial ni cobertura temporal perfecta.

## Entrenamiento y prueba temporal

Se compararon RF y GBT de Spark MLlib para las seis combinaciones. Se seleccionó en objetivos 2024 con entrenamiento anterior; se reajustó hasta objetivos 2024 y se evaluó una vez en objetivos 2025–2026. Se purgaron etiquetas de entrenamiento que alcanzaran el primer origen de la cohorte siguiente. El canal endémico usa media + 2 desviaciones muestrales, años anteriores y al menos dos años observados; el test congela la referencia en 2020–2024. No se usó split aleatorio.

Los imputadores de mediana se ajustaron dentro de cada corte, sin rellenar el histórico. Los seis modelos usan 17 variables: rezagos de lluvia/casos, suma de lluvia, temperatura, humedad, porcentaje SAR del área elegible y densidad. Los valores contemporáneos desconocidos en disponibilidad se admiten únicamente como experimento retrospectivo; disponibilidades conocidas futuras se enmascaran, y as_of excluye también las desconocidas. No se afirma capacidad operativa histórica ni ausencia de sesgo por revisiones retrospectivas o máscaras satelitales posteriores.

| Enfermedad | Horizonte | Modelo | N test | Recall | F1 | AUC |
|---|---:|---|---:|---:|---:|---:|
| Dengue | 2 | GBT | 1846 | 0.555 | 0.362 | 0.635 |
| Dengue | 3 | GBT | 1846 | 0.503 | 0.364 | 0.616 |
| Dengue | 4 | GBT | 1846 | 0.500 | 0.325 | 0.622 |
| Leptospirosis | 2 | GBT | 1946 | 0.189 | 0.267 | 0.696 |
| Leptospirosis | 3 | GBT | 1946 | 0.180 | 0.246 | 0.688 |
| Leptospirosis | 4 | GBT | 1946 | 0.207 | 0.285 | 0.700 |

Recall se prioriza para reducir brotes omitidos; precisión, F1, AUC, soportes y matrices de confusión evitan ocultar falsas alarmas. La selección usa solo validación, con precisión >=0,20 y tasa positiva <0,95 como elegibilidad; existe fallback documentado si ningún candidato cumple. El test no selecciona algoritmo ni umbrales. El recall de leptospirosis sigue siendo bajo. Los scores no son probabilidades calibradas ni avisos sanitarios oficiales.

No se reutilizaron los modelos real-a08ba63-v1. Los seis nuevos PipelineModel están en `/models/real-a08ba63-0ba66f26d054-bd60344f-d49d2b95` y fueron recargados en otro proceso Spark. La versión anterior sigue en HDFS. Runtime observado: Python 3.10.12, Spark 3.5.3, Java 17.0.12; Hadoop 3.3.6 y Kafka 3.8.0. Las huellas vinculan datos, adaptadores, features y entrenamiento. El modelo mock nuevo usa mock-v2; mock-v1 se conserva en el proyecto fuente.

## Flujo real observado

Replay de SE 47–48/2026: 96 eventos, 24 provincias. Structured Streaming produjo 288 alertas puntuadas y únicas, con la nueva versión y modo real. La lectura independiente de Kafka confirmó las mismas identidades. SQLite contiene 96 eventos, 0 rechazos y 0 publicaciones pendientes. Los seis filtros enfermedad/horizonte muestran 24 provincias y dos gráficos sin excepciones en AppTest. Evidencia: evidencias/e2e-real.json.

Kafka comparte experimentos, aislados mediante cabeceras data_mode/model_version, estado y checkpoint propios. Los consumidores externos deben seleccionar su contexto; no se presenta como un registro global de revisiones entre snapshots ni como exactly-once extremo a extremo. La salida existe además en HDFS y en JSONL materializado para el dashboard.

## Identidad y reproducción

AfterRain conserva logo de gota/ondas, colores y reglas de afterflood-marca.html, proporcionado desde Descargas. IBM Plex Sans se incorpora con licencia OFL para evitar dependencia tipográfica remota. Mapas y niveles usan los colores de marca, nombres provinciales y scores con dos decimales; opciones técnicas dentro de desplegables. La serie solo llega hasta el origen seleccionado, deja huecos desconocidos y utiliza un eje de casos con marcas enteras.

El comando único automatiza fuentes, fixtures, batch, modelos, streaming, replay y verificación de Streamlit. Se reutiliza el proyecto alerta-integrado y los volúmenes existentes, con checkouts secuenciales. No se usan rutas absolutas al proyecto anterior ni instalaciones globales. Los artefactos regenerables están excluidos de Git. Las pruebas completas registran 83 aprobadas; la aceptación de HDFS/Kafka/dashboard se documenta por separado.

El clon limpio sin artefactos regeneró seis modelos mock, 8.640 filas y 288 alertas confirmadas en Kafka; los seis filtros pasaron. La auditoría final registra el cambio de modo, reinicio y estado de publicación. Este informe no sustituye el artículo académico APA 7 ni el video.

## Límites pendientes

Porcentaje SAR sobre área provincial total; verificación completa del calendario MSP; fechas históricas de publicación/vintages; sesgo de disponibilidad de la población 2022 y máscara JRC; ampliación de cobertura epidemiológica y validación sanitaria. Faltan artículo final de 15–20 páginas APA 7, captura válida de agua en Earth Engine y video <=10 minutos con participación estudiantil. No se declara cumplimiento académico total.
