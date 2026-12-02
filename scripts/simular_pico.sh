#!/usr/bin/env bash
# Simula o pico da Black Friday: dispara N execuções da DAG AO MESMO TEMPO pela API REST.
#
# Uso:  ./scripts/simular_pico.sh [execucoes=5] [tempo_processamento_s=20]
# Variáveis opcionais: AIRFLOW_URL (http://localhost:8088), AIRFLOW_USER/AIRFLOW_PASSWORD (admin/admin)
set -euo pipefail

EXECUCOES="${1:-5}"
TEMPO="${2:-20}"
URL="${AIRFLOW_URL:-http://localhost:8088}"
AUTH="${AIRFLOW_USER:-admin}:${AIRFLOW_PASSWORD:-admin}"
DAG="calango_captura_marketplace"
LOTE="pico_$(date +%Y%m%dT%H%M%S)"

# A DAG nasce pausada: despausa para as execuções andarem
curl -fsS -u "$AUTH" -X PATCH -H 'Content-Type: application/json' \
  "$URL/api/v1/dags/$DAG" -d '{"is_paused": false}' > /dev/null

echo "$(date '+%H:%M:%S') disparando $EXECUCOES execuções simultâneas ($TEMPO s por captura, lote $LOTE)"
for i in $(seq 1 "$EXECUCOES"); do
  curl -fsS -u "$AUTH" -X POST -H 'Content-Type: application/json' \
    "$URL/api/v1/dags/$DAG/dagRuns" \
    -d "{\"dag_run_id\": \"${LOTE}_$i\", \"conf\": {\"tempo_processamento_s\": $TEMPO}}" \
    -o /dev/null -w "  ${LOTE}_$i -> HTTP %{http_code}\n" &
done
wait
echo "$(date '+%H:%M:%S') $EXECUCOES execuções criadas = $((EXECUCOES * 3)) capturas de ${TEMPO}s na fila"
