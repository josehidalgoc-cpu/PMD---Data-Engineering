# Atajos (equivalentes a los comandos de docker compose). Requiere .env (cp .env.example .env)
.PHONY: up down logs ps test batch replay verify-kafka demo-sintetico extraer-msp train-mock verify-mock stream-demo stream-replay
up:            ; docker compose up --build -d
down:          ; docker compose down
logs:          ; docker compose logs -f --tail=100
ps:            ; docker compose ps
test:          ; python -m pytest tests -q
batch:         ; docker compose --profile jobs run --rm batch
replay:        ; docker compose --profile jobs run --rm productor
verify-kafka:  ; docker compose --profile jobs run --rm consumidor-prueba
# Carga datos SINTÉTICOS en HDFS y ejecuta batch+replay: sólo para probar la tubería, NO es evidencia.
demo-sintetico:
	docker compose --profile jobs run --rm ingesta python -m tests.data.cargar_sintetico_en_almacen
	FECHA_CORTE=2025-06-28 FECHA_INICIO=2023-10-01 docker compose --profile jobs run --rm batch
	$(MAKE) replay
extraer-msp:
	docker compose --profile jobs run --rm ingesta python -m ingesta.msp.extraer_tablas --tipo vectores --debug
	docker compose --profile jobs run --rm ingesta python -m ingesta.msp.extraer_tablas --tipo zoonoticas --debug
	docker compose --profile jobs run --rm ingesta python -m ingesta.msp.construir_serie_semanal
	docker compose --profile jobs run --rm ingesta python -m ingesta.msp.extraer_graficos_dengue
	docker compose --profile jobs run --rm ingesta python -m ingesta.msp.unir_series

# Entrenamiento, persistencia y relectura en fixtures mock; nunca evidencia epidemiológica.
train-mock:
	docker compose -p alerta-integrado --profile jobs run --rm train-mock
verify-mock:
	docker compose -p alerta-integrado --profile jobs run --rm verify-mock-models
stream-demo:
	docker compose -p alerta-integrado --profile demo up -d streaming dashboard
stream-replay:
	docker compose -p alerta-integrado --profile demo run --rm replay-mock
