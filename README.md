# Sistema de alerta temprana de brotes post-inundación (dengue y leptospirosis) — Data Engineering

Proyecto de Procesamiento Masivo de Datos (UEES). Objetivo: predecir, por **provincia × semana epidemiológica**,
el riesgo de brote de dengue o leptospirosis en Ecuador después de inundaciones, combinando casos del MSP, lluvia,
clima y agua estancada detectada por satélite.

Esta parte (José Luis) cubre infraestructura, ingesta, integración batch y productores Kafka. La parte de
Justin (modelo, streaming, alertas, dashboard) consume las salidas descritas en el contrato
`contratos/CONTRATO_INTEGRACION_Justin_Jose_Luis.md` (v1.0).

## 1. Arquitectura

```
 Fuentes                     Ingesta (Python)                HDFS /raw            Spark batch             HDFS /processed
 MSP gacetas PDF  ───────►  ingesta/msp         ───────►  /raw/msp        ─┐
 CHIRPS (GEE)     ───────►  ingesta/chirps      ───────►  /raw/chirps      │
 Open-Meteo API   ───────►  ingesta/openmeteo   ───────►  /raw/openmeteo   ├─► integrar_historico ─► historico-semanal (Parquet)
 Sentinel-1 (GEE) ───────►  ingesta/sentinel1   ───────►  /raw/sentinel1   │                         + _metadata (manifiesto)
 INEC población   ───────►  ingesta/poblacion   ───────►  /raw/poblacion   │
 Límites HDX/INEC ───────►  ingesta/cartografia ───────►  /raw/cartografia ┘
                                                                                      │
                                          productores/replay_producer ◄───────────────┘
                                                      │
                                        Kafka: casos-reportados, clima ──► (Justin) Spark Streaming → alertas-riesgo → dashboard
```

| Fuente | Qué aporta | Cómo se obtiene |
|---|---|---|
| MSP – Gacetas de enfermedades vectoriales | Casos de dengue por provincia y semana | PDF semanales; extracción de tablas (PyMuPDF) y de gráficos vectoriales por provincia |
| MSP – Gacetas de eventos zoonóticos | Casos de leptospirosis por provincia y semana | PDF semanales; extracción de tablas |
| CHIRPS diario (UCSB-CHG) | Lluvia (mm) | Google Earth Engine, media por provincia |
| Open-Meteo Historical API | Temperatura y humedad | Punto en la capital de cada provincia |
| Sentinel-1 GRD (ESA/Copernicus) | % del área provincial con agua estancada | Google Earth Engine, detección de cambio (UN-SPIDER) |
| INEC Censo 2022 + límites HDX | Densidad poblacional y GeoJSON de 24 provincias | Archivos estáticos |

## 2. Levantar el clúster
```bash
cp .env.example .env
docker compose up --build -d     # HDFS + Kafka + Spark; crea /raw, /processed, /models y los tópicos
docker compose ps                # 5 contenedores en "Up"
```
UIs: HDFS `http://localhost:9870` · Spark master `http://localhost:8080` · Kafka desde el host `localhost:29092`.

Versiones fijadas: Hadoop 3.3.6, Kafka 3.8.0 (KRaft), Spark 3.5.3 (Scala 2.12, Java 17), Python 3.11 en las imágenes,
conector `spark-sql-kafka-0-10_2.12:3.5.3`. Los datos de HDFS no persisten con `docker compose down`; se vuelven a
cargar con el pipeline.

## 3. Pipeline completo
La ingesta puede correr en local escribiendo a `data/almacen/` o dentro del contenedor escribiendo a HDFS, según `HDFS_URI`:
```bash
export HDFS_URI="file://$PWD/data/almacen"     # local
```
```bash
# Cartografía y población
python -m ingesta.cartografia.preparar_cartografia --entrada data/local/ecu_admin1.shp
python -m ingesta.poblacion.preparar_poblacion                    # usa data/static/poblacion_censo2022.csv

# MSP: descarga (~380 PDF), extracción, serie semanal y unión
python -m ingesta.msp.descargar_gacetas --tipo vectores   --indice <URL índice anual>
python -m ingesta.msp.descargar_gacetas --tipo zoonoticas --indice <URL índice anual>
make extraer-msp

# Clima y satélite (Earth Engine, proyecto GEE propio)
python -m ingesta.chirps.gee_chirps              --proyecto <GEE> --desde 2019-12-01 --hasta 2026-11-30
python -m ingesta.openmeteo.descargar_openmeteo  --desde 2019-12-01 --hasta 2026-12-05
python -m ingesta.sentinel1.gee_sentinel1_agua   --proyecto <GEE> --desde 2019-12-29 --hasta 2026-12-05

# Integración y streaming
make batch                        # -> /processed/historico-semanal + manifiesto (FECHA_CORTE en .env)
make replay && make verify-kafka  # publica semanas históricas en Kafka y verifica que llegan
```
Earth Engine requiere `earthengine authenticate` una vez. El mapa de agua estancada para el informe está en
`ingesta/sentinel1/mapa_agua_estancada.js` (pegar en code.earthengine.google.com). Guía de capturas: `docs/guia_capturas.md`.

## 4. Salidas
* `/processed/historico-semanal`: Parquet particionado por `anio` y `semana_epidemiologica`; 8 688 filas
  (24 provincias × 362 semanas, SE 1/2020 a SE 48/2026). Columnas según el contrato: casos de dengue y leptospirosis,
  lluvia, temperatura, humedad, agua estancada, densidad, fecha de corte y disponibilidad.
* `/processed/_metadata/historico-semanal.json`: manifiesto de calidad (nulls por columna y provincia, fuentes, métodos).
* `/processed/_metadata/validacion_historico.json`: validaciones (duplicados, rangos, fechas futuras), todas en OK.
* `/raw/cartografia/provincias.geojson` y tópicos Kafka `casos-reportados` y `clima`.

**Fecha de corte de los datos:** 2026-12-10. Los datos del MSP son preliminares y pueden cambiar en revisiones posteriores.

## 5. Cómo se extraen los datos del MSP
* Cada gaceta trae, por provincia, el **acumulado del año** y el dato de la última semana. La serie semanal se obtiene
  **restando acumulados de gacetas consecutivas**. Una gaceta solo se usa si la suma provincial coincide con el total
  nacional impreso; si no trae total, se usa marcada `validada = false`.
* **Dengue 2021–2026** sale de los gráficos vectoriales por provincia de la gaceta SE 48/2026 (los valores exactos están
  incrustados en el PDF) y se valida contra las tablas de cierre de cada año. **Dengue 2020** y **leptospirosis**
  salen de las tablas semanales.
* Regla del contrato: un dato faltante es **null**, nunca 0, y nunca se reparten ni se interpolan casos.
  La columna `flag` indica por qué falta (`falta_gaceta`, `revision_negativa`, `provincia_sin_grafico`, etc.).

## 6. Limitaciones
* **Dengue 2021** está incompleto (≈ 2/3 del total oficial): en los gráficos la serie de ese año aparece cortada.
* **Carchi y Tungurahua** no tienen gráfico en la gaceta: su dengue semanal desde 2021 es null.
* **Leptospirosis**: hay dato en 50–84 % de las semanas según el año, y pocos casos (cientos al año en todo el país).
* **Retraso de publicación**: la gaceta de la SE *n* informa hasta la SE *n−1*.
* **Sentinel-1**: 15 % de semanas sin imagen (null), más en 2022–2024 porque Sentinel-1B dejó de funcionar en
  diciembre de 2021. Los arrozales inundados de Guayas y Los Ríos cuentan como agua estancada (también son criaderos).
  Tungurahua tiene poca área plana y baja, así que su porcentaje es ruidoso.
* **CHIRPS** en Earth Engine llega hasta 2026-10-31: la lluvia de noviembre de 2026 es null.
* **Clima**: un solo punto por provincia (la capital); no representa toda la provincia en zonas de mucha altitud.
* `clima_disponible_desde` es null (no recuperable); una sola versión retrospectiva no demuestra capacidad
  predictiva operativa.

## 7. Pruebas
```bash
pip install -r requirements-dev.txt && python -m pytest tests -q
```
Los fixtures sintéticos para desarrollo están en `contratos/fixtures/sintetico/`
(`HDFS_URI=file://$PWD/contratos/fixtures/sintetico`).
