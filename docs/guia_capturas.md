> Antecedente de infraestructura. Para el checkout oficial, Engine WSL y servicios actuales, usar [la guía de demostración](GUIA_DEMOSTRACION.md) y [la auditoría final](AUDITORIA_FINAL.md).

# Guía de capturas — José Luis (Data Engineering)

La consigna pide capturas numeradas y tituladas según APA 7. Según el contrato, a José Luis le tocan: Docker, HDFS, tópicos de entrada de Kafka y el mapa de Earth Engine. Spark UI de entrenamiento/streaming, alertas, métricas y dashboard son de Justin; la captura de Spark de esta guía es la del **batch**.

Formato APA 7 de cada figura (encima de la imagen):

> **Figura N**
> *Título en cursiva*
> [captura]
> *Nota.* Elaboración propia.

Antes de empezar: Docker Desktop abierto y el clúster arriba (`docker compose ps`, los 5 contenedores en *Up*).

---

## Ya tomadas
- Figura 1. Clúster levantado en Docker.
- Figura 2. Interfaz web de HDFS (http://localhost:9870 → *Utilities → Browse the file system*), con `/raw` y `/processed/historico-semanal`.

---

## Figura 3 — Tópicos de Kafka con mensajes

1. En una terminal, en la carpeta del proyecto, envía unas semanas de replay:
   ```
   docker compose --profile jobs run --rm productor python -m productores.replay_producer --desde 2023-08 --hasta 2023-12 --delay-seconds 1
   ```
   Captura la terminal mientras salen los mensajes.
2. En otra terminal, verifica que llegan:
   ```
   docker compose --profile jobs run --rm consumidor-prueba
   ```
3. (Opcional, se ve mejor) Lista de tópicos y cantidad de mensajes:
   ```
   docker exec alerta-temprana-kafka-1 bash -c "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"
   docker exec alerta-temprana-kafka-1 bash -c "/opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic casos-reportados"
   ```
   Si la ruta `/opt/kafka/bin` no existe, prueba `kafka-topics --bootstrap-server localhost:9092 --list`.

Título sugerido: *Tópicos de Kafka casos-reportados y clima recibiendo eventos del productor de replay.*

---

## Figura 4 — Spark UI con el job batch

1. Abre http://localhost:8080 (Spark master).
2. Vuelve a correr el batch para que aparezca como aplicación reciente:
   ```
   docker compose --profile jobs run --rm batch
   ```
3. Mientras corre, la aplicación aparece en *Running Applications* y su UI (jobs y stages) en http://localhost:4040. Al terminar queda en *Completed Applications* de http://localhost:8080.
4. Captura la lista de *Completed Applications* y, si alcanzas, la pestaña *Jobs* en el puerto 4040.

Título sugerido: *Spark UI con el job batch que integra las fuentes en /processed/historico-semanal.*

---

## Figura 5 — Mapa de agua estancada en Earth Engine

1. Entra a https://code.earthengine.google.com con la cuenta del proyecto `tranquil-tiger-517619-s5`.
2. Pega este script en el editor central y presiona **Run**. Usa el mismo método que `ingesta/sentinel1/gee_sentinel1_agua.py`, para la SE 10 de 2023 (5–11 de marzo, El Niño):

```javascript
// Agua estancada Sentinel-1 — Ecuador, SE 10 de 2023 (mismo método del pipeline)
var ini = ee.Date('2023-03-05'), fin = ini.advance(7, 'day');
var ecu = ee.FeatureCollection('FAO/GAUL/2025/level1')
  .filter(ee.Filter.eq('ISO3_CODE', 'ECU'));

function s1(desde, hasta) {
  return ee.ImageCollection('COPERNICUS/S1_GRD')
    .filterBounds(ecu).filterDate(desde, hasta)
    .filter(ee.Filter.eq('instrumentMode', 'IW'))
    .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VH'))
    .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VV'));
}

// Semana: mediana + mediana focal 30 m. Referencia: mediana VH de los 12 meses previos (solo pasado).
var comp = s1(ini, fin).select(['VH', 'VV']).median().focalMedian(30, 'circle', 'meters');
var ref = s1(ini.advance(-365, 'day'), ini).select('VH').median().focalMedian(30, 'circle', 'meters');

var perm  = ee.Image('JRC/GSW1_4/GlobalSurfaceWater').select('occurrence').gte(90).unmask(0);
var plano = ee.Terrain.slope(ee.Image('USGS/SRTMGL1_003')).lt(5);
var bajo  = ee.Image('MERIT/Hydro/v1_0_1').select('hnd').lte(15);

var agua = comp.select('VH').lt(-16)
  .and(comp.select('VV').lt(-15))
  .and(comp.select('VH').subtract(ref).lte(-3))
  .and(perm.not()).and(plano).and(bajo);

Map.centerObject(ecu, 7);
Map.setOptions('HYBRID');
Map.addLayer(perm.selfMask().clip(ecu), {palette: ['0000ff']}, 'Agua permanente (JRC)');
Map.addLayer(agua.selfMask().clip(ecu), {palette: ['ff0000']}, 'Agua estancada SE 10-2023');
Map.addLayer(ee.Image().byte().paint(ecu, 0, 1), {palette: ['ffff00']}, 'Provincias');
```

3. Acerca el mapa a la cuenca del Guayas (Guayas y Los Ríos), donde se ven las manchas rojas. Abre el panel *Layers* para que se vea la leyenda de capas y captura.
4. Si quieres comparar, cambia la fecha a `'2023-09-03'` (temporada seca) y toma una segunda captura: debería verse mucho menos rojo.

Título sugerido: *Agua estancada detectada con Sentinel-1 en la costa ecuatoriana, semana epidemiológica 10 de 2023.*

*Nota para la figura:* Elaboración propia con Google Earth Engine; Sentinel-1 GRD (ESA/Copernicus), JRC Global Surface Water, SRTM y MERIT Hydro. Rojo: agua estancada nueva; azul: agua permanente.

---

## Orden de las figuras en el informe
| Figura | Contenido | Responsable |
|---|---|---|
| 1 | Clúster en Docker | José Luis ✅ |
| 2 | HDFS con directorios | José Luis ✅ |
| 3 | Kafka con mensajes | José Luis |
| 4 | Spark UI (batch) | José Luis |
| 5 | Mapa de agua estancada (Earth Engine) | José Luis |
| 6+ | Spark streaming/entrenamiento, métricas, dashboard | Justin |
