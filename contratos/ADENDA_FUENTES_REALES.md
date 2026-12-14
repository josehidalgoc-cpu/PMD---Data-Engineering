# Aclaración de fuentes reales · AfterRain

Fecha: 14-12-2026. El contrato v1 propuesto se conserva íntegro; esta nota documenta diferencias observadas, no una certificación de cumplimiento.

El CSV Sentinel-1 publicado en a08ba63 contiene `agua_estancada_pct = 100 × agua_m2 / base_m2`. `base_m2` es área observada sin agua permanente, pendiente <5° y HAND ≤15 m, con cobertura ≥60% de la provincia. No es `100 × agua_m2 / total_m2`. El CSV no guarda las áreas necesarias para convertirlo al porcentaje provincial total. Se conserva el valor fuente y su nombre de transporte por compatibilidad con los productores existentes; en el manifiesto y el vector ML se identifica como **agua_estancada_area_elegible_pct_t**. Toda lectura del campo de transporte debe aplicar esta aclaración. No se sustituyen nulos por cero ni se inventa la conversión.

El requisito académico de porcentaje del área provincial permanece parcial. Obtener/exportar `agua_m2` y `total_m2`, verificar la máscara histórica y la cobertura antes de certificarlo. Las observaciones actuales sí sirven como covariable retrospectiva experimental.

Open-Meteo entrega temperatura en °C y humedad relativa 0–100, un punto en la capital de cada provincia, agregado a semana solo con ≥5 días válidos. CHIRPS exige siete días para la suma semanal. La población es referencia INEC 2022 de procedencia secundaria explícita, dividida por área geodésica; no se le atribuye disponibilidad anterior al censo.

No existen publicaciones históricas verificadas para clima/SAR/población. Las disponibilidades se conservan nulas. El modo retrospectivo permite analizar covariables observadas de la semana origen y enmascara disponibilidades conocidas futuras; el modo as_of exige fecha conocida ≤ origen. No se declara desempeño operativo ni ausencia de sesgo de revisiones retrospectivas.

No cambian claves, tópicos, umbrales, valores originales ni esquema obligatorio de 17 campos. Los seis objetivos siguen siendo dos enfermedades × horizontes 2/3/4.

## Aislamiento de experimentos Kafka

El replay automático añade cabeceras `data_mode` y `model_version`, conservando el JSON y las claves pactadas. Cada experimento usa estado SQLite y checkpoint propios; el consumidor filtra esas cabeceras antes de aplicar eventos. La identidad de deduplicación de esta demostración se interpreta dentro de ese contexto. Los tópicos compartidos pueden conservar experimentos anteriores con el mismo `event_id` JSON; un consumidor externo debe seleccionar su modo/versión. No se presenta como un registro global de revisiones ni como exactly-once extremo a extremo. Un flujo operativo multi-vintage requiere acordar la asignación monotónica de revisiones entre snapshots.
