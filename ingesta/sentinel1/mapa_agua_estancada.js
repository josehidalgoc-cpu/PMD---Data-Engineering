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
