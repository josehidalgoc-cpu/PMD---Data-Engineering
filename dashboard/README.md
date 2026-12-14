# Dashboard AfterRain

Streamlit y Plotly: Panorama, Análisis temporal, Modelos, Fuentes y Trazabilidad. Los filtros son globales; las rutas y versiones quedan en Ajustes. `client.toolbarMode = "viewer"` oculta Deploy y herramientas de desarrollo con la [configuración oficial](https://docs.streamlit.io/develop/api-reference/configuration/config.toml).

Las métricas y matrices proceden del manifiesto de la versión activa. El canal reutiliza `build_endemic_channels` del ML; las importancias se leen de los PipelineModel persistidos, respetando el orden del VectorAssembler. `infraestructura/pipeline_stage.sh` regenera `outputs/<modo>/dashboard-analytics.json` automáticamente en la etapa `models`. Si cambia la versión o falta el archivo, esas vistas indican que no están disponibles.

Para regenerar **solo esa lectura** manualmente, sin entrenar, desde el mismo Compose existente:

```bash
docker compose exec -e SPARK_MASTER=local[1] spark-master /opt/spark/bin/spark-submit --master 'local[1]' --conf spark.sql.shuffle.partitions=2 /app/dashboard/export_model_views.py --mode real --force
```

La pestaña **Trazabilidad** lee en modo solo lectura los manifiestos, `streaming/state/*.sqlite` (`?mode=ro`), marcadores y JSONL de alertas, sin consultar el socket Docker ni sondear servicios remotos. ROC y Precision–Recall se omiten: no existen pares score–etiqueta guardados y se evita recalcular la evaluación.

Pruebas específicas: `docker compose exec dashboard python -m unittest discover -s /app/tests/dashboard -v` y `docker compose exec dashboard python /app/tests/dashboard/check_render.py` (esta última usa los artefactos reales locales).
