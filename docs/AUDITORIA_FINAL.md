# Auditoría final · AfterRain en el repositorio oficial

Fecha: 14-12-2026, America/Bogota. Base oficial a08ba63, rama feature/afterrain-integracion. Alcance: revisión de código, datos publicados, pruebas y ejecución local WSL2/Docker. Esta es una auditoría de integración; no es una certificación epidemiológica.

## Resultados comprobados

| Criterio | Evidencia observada |
|---|---|
| Historial oficial | Descendencia de origin/main; sin historiales independientes, force push ni cambios a main |
| Trabajo y datos de José Luis | Ningún archivo bajo data/ cambiado; README original conservado; cambios compartidos revisados |
| Recuperación del snapshot | Omisión identificada en el cargador HDFS de solo tres fuentes; árbol oficial contiene los seis grupos |
| Fuentes | 393 archivos raw, 378 PDF verificados, CSV con cobertura/tipos/unidades/nulos y sin punteros LFS |
| Extracción MSP | Tablas reconciliadas, gráficos calibrados y recorte a publicación; 12.323 observaciones, sin rellenar huecos con cero |
| Histórico HDFS | 8688 filas; 24 provincias x 362 semanas; Parquet Snappy particionado; 0 duplicados/rangos inválidos |
| Variables | Temperatura/humedad completas; 1.310 nulos SAR preservados; densidad de referencia 2022 |
| Prevención de fuga directa | Rezagos por calendario, etiquetas separadas, canal anterior/congelado, medianas por corte y purga de límites temporales |
| RF y GBT | 12 candidatos en validación; seis ganadores GBT; métricas de prueba registradas sin usarlas para seleccionar |
| Persistencia ML | Seis PipelineModel recargados en proceso Spark distinto; real-a08ba63-v1 permanece en HDFS |
| Flujo REAL | 96 entradas -> 288 alertas únicas/puntuadas, confirmadas en Kafka; 0 rechazos y 0 pendientes en outbox |
| Dashboard | Seis combinaciones de filtros, rankings de 24 provincias, mapa/serie y cartografía por ID; AppTest sin excepciones |
| Marca | Logo/colores de referencia, IBM Plex Sans con licencia incluida, valores con dos decimales, opciones técnicas desplegables |
| Pruebas | 83 aprobadas en 141,85 s; corrida previa de seis unitarias puras, incluidas en esa misma suite; comprobaciones HDFS/Kafka y AppTest separadas |

## Prueba del checkout limpio y reinicio

El clon limpio del commit ba62162 comenzó con Git limpio y sin modelos, outputs, Ivy, estado, alertas ni Parquet del fixture. El comando `DATA_MODE=mock docker compose up -d --build` terminó con salida 0: regeneró 8.640 filas sintéticas y seis PipelineModel, produjo 288 alertas únicas a partir de 96 entradas y pasó las seis combinaciones de filtros con 24 provincias. Una lectura independiente confirmó las salidas en Kafka; sin rechazos ni publicaciones pendientes. Evidencias: `evidencias/checkout-limpio.json` y `evidencias/e2e-mock.json`. El retorno a REAL terminó con salida 0 y reutilizó fuentes, histórico, modelos y replay. La fecha de entrenamiento y el SHA-256 del JSONL real permanecen idénticos; 288 alertas confirmadas otra vez en Kafka, seis filtros aprobados, cero rechazos/pendientes. Siete servicios persistentes saludables y ocho inicializadores con salida 0; el dashboard vuelve a montar D:/AfterRain. Evidencias: `evidencias/reinicio.json`, `evidencias/infraestructura-final.json` y `evidencias/e2e-real.json`.

Se conserva un único proyecto Compose, alerta-integrado, con checkouts secuenciales y los volúmenes nombrados existentes. No se eliminaron volúmenes ni recursos ajenos. Los inicializadores preparan datos/modelos automáticamente. Las imágenes base Hadoop/Kafka/Spark y las dependencias compatibles se reutilizan; paquetes nuevos solo dentro de imágenes. No se instala globalmente.

## Requisitos obligatorios y límites

| Requisito académico | Estado y límite |
|---|---|
| Compose: HDFS, Kafka, Spark y comando único | Implementado; evidencia de arranque y regeneración en registros de aceptación |
| Zonas /raw, /processed, /models y Parquet particionado | Verificado en HDFS |
| Extracción de PDF MSP | Verificada con originales y SHA; cobertura epidemiológica parcial, no todos los casos/semanas recuperados |
| CHIRPS, temperatura y humedad | Integrados; lluvia faltante permanece nula; Open-Meteo es una muestra puntual provincial |
| Porcentaje provincial de agua estancada | **Parcial**: CSV usa área observada elegible; falta exportar áreas para convertir al denominador provincial |
| Casos anteriores y densidad | Integrados; densidad 2022 constante y de transcripción secundaria, con disponibilidad histórica desconocida |
| RF/GBT, validación temporal, Recall/F1/AUC | Verificado; recall de leptospirosis bajo, modelos sin calibración ni validación sanitaria |
| Anticipación 2–4 semanas | Objetivos/calendario e inferencia implementados; no se acredita operación as-of sin publicaciones verificadas |
| Tres tópicos y Structured Streaming | Flujo real verificado; no se promete exactly-once ni revisiones globales multi-vintage |
| Mapa, ranking, casos/lluvia y filtros | Verificados con datos reales; capturas adaptables en evidencias |
| Repositorio y README | Código, contrato/adenda, documentación y evidencias revisados; publicación registrada al cierre |
| Artículo de 15–20 páginas APA 7 | **Pendiente** de entrega académica final; los informes de ingeniería no lo sustituyen |
| Figuras APA: Docker/HDFS/Kafka/Spark/agua/métricas/dashboard | Evidencias técnicas parciales disponibles; falta completar el conjunto numerado, especialmente Earth Engine |
| Video <=10 minutos con al menos un estudiante | **Pendiente** de grabación y enlace; guía de demostración incluida |

El calendario domingo–sábado/SE1 con 4 de enero es una convención del módulo original: falta verificación oficial completa. No se atribuyen publicaciones históricas a HTTP Last-Modified; las disponibilidades desconocidas son null. La máscara JRC posterior y la referencia poblacional 2022 limitan experimentos anteriores a su disponibilidad. El test retrospectivo no acredita prevención clínica real.

Los 25 avisos de la suite provienen de APIs de pandas/PySpark en transición; se conservan versiones y resultados observados. Plotly advierte de una API cartográfica deprecada, funcional en la versión fijada. No se cambió la tecnología que ya funciona.

## Incidencias corregidas y alcance de las pruebas

Se corrigieron finales de línea Bash (regla eol=lf), generación automática del fixture que faltaba en Git, construcción explícita del dashboard, dependencia de una imagen extractora no reproducible, carga de las seis fuentes, uso del filesystem de la URI al archivar HDFS, selección de Total en PDF y fixtures desactualizados. El reinicio de WSL interrumpió el Engine nativo durante la validación; se reanudó con los volúmenes y una sesión WSL activa, sin configuración global ni pérdida de datos. Se eliminó un chmod recursivo de miles de artefactos que retrasaba cada inicialización.

Los informes históricos del snapshot se conservan como antecedentes y no se usan como prueba de esta ejecución. Las métricas nuevas están en `evidencias/modelos-manifest.json`; las anteriores no se presentan como resultados de este dataset. Los registros de almacenamiento, cachés, SQLite, checkpoints, modelos binarios y outputs de ejecución quedan fuera de Git.

## Publicación

Rama [feature/afterrain-integracion](https://github.com/josehidalgoc-cpu/PMD---Data-Engineering/tree/feature/afterrain-integracion) publicada y [PR #1](https://github.com/josehidalgoc-cpu/PMD---Data-Engineering/pull/1) abierto en borrador hacia main, sin merge. Main se mantiene en a08ba63. La evidencia de publicación identifica el commit validado; este registro se agrega después como documentación.
