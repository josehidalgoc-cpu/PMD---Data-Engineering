# Demostración AfterRain · máximo 10 minutos

Ejecutar desde Ubuntu WSL2 y el Engine que conserva el clúster. No iniciar simultáneamente el snapshot anterior. La participación de al menos un estudiante y la grabación/publicación del video siguen siendo entregables humanos.

1. **0:00–1:00 · Problema y alcance.** Brotes tras inundaciones, provincias de Ecuador, dengue/leptospirosis, horizonte 2–4 semanas. Aclarar que son scores experimentales retrospectivos.
2. **1:00–2:00 · Repositorio e infraestructura.** Mostrar la rama oficial y `docker compose ps -a`: servicios saludables e inicializadores con salida 0. HDFS/Spark/Kafka y persistencia en volúmenes; no es necesario levantar otro clúster.
3. **2:00–3:30 · Fuentes y calidad.** Abrir HDFS (localhost:9870), `/raw`, `/processed`, `/models`. Mostrar el histórico Parquet y manifiestos. Presentar Open-Meteo completo y SAR con nulos. Explicar el denominador SAR elegible, la referencia poblacional 2022 y la disponibilidad desconocida.
4. **3:30–5:00 · Spark y modelos.** Spark UI (localhost:8080), jobs batch/ML/streaming. Mostrar `outputs/real/model-manifest.json`: RF/GBT, selección en 2024, test 2025–2026, purga temporal, Recall/F1/AUC y matrices. Priorizar recall sin ocultar falsas alarmas o soporte bajo. Abrir `model-verification.json` para la recarga independiente desde HDFS.
5. **5:00–6:30 · Flujo en Kafka.** Mostrar tópicos y mensajes de entrada/salida. El replay automático publica las dos últimas semanas con soporte suficiente. Cabeceras de modo/versión aíslan datasets; el JSON conserva el contrato. Mostrar la evidencia e2e con alertas, outbox vacío y lectura independiente de Kafka.
6. **6:30–8:30 · Dashboard.** localhost:8501. Mostrar marca AfterRain, cambiar enfermedad y horizonte, comparar semanas, recorrer mapa, ranking y serie provincial. El mapa se une por ID INEC; gris significa sin datos. Seleccionar provincia por nombre y exportar ranking. Los controles de rutas/versiones quedan dentro de desplegables.
7. **8:30–10:00 · Reproducibilidad y límites.** Mostrar pruebas, evidencia de arranque limpio y reinicio. No presentar mocks como resultados reales. Enumerar cobertura epidemiológica parcial, calendario oficial pendiente, disponibilidad histórica desconocida, porcentaje SAR distinto del provincial y entregables APA/video pendientes.

## Comandos de consulta

```bash
docker compose ps -a
docker compose logs --tail 20 sources-init batch-init models-init streaming replay-mock dashboard-ready
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec namenode hdfs dfs -ls /processed/_metadata
docker compose exec namenode hdfs dfs -ls /models
```

El video debe mostrar el flujo ya producido por el comando único; no editar JSON para simular alertas. Para repetir eventos con otra versión, cambiar datos/código de forma justificada y usar el bootstrap. No borrar checkpoints/volúmenes como paso de demostración.

## Figuras APA que aún deben formar parte del artículo

Docker con servicios saludables; HDFS con zonas y Parquet; Kafka con mensajes; Spark UI con jobs; mapa de agua estancada de Earth Engine; métricas; dashboard final. Usar figuras numeradas, título y nota de procedencia. Las capturas del dashboard y las evidencias automáticas de este repositorio no sustituyen el mapa Earth Engine ni un artículo de 15–20 páginas.
