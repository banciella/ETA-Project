"""DAG do fechamento do dia do projeto ETA.

Roda os jobs em lote na ordem certa: para o streaming, gera os Golds,
treina o modelo, empacota o Gold para a AWS e desliga o Docker.
"""
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJETO = "/mnt/c/ETA_Project/Data-Engineer-Root"
SAIDA_TGZ = "/mnt/c/Users/EcomTech/Downloads/gold_upload.tgz"

default_args = {
    "retries": 1,                         # se falhar, tenta mais uma vez
    "retry_delay": timedelta(minutes=2),  # esperando 2 minutos
}

with DAG(
    dag_id="fechamento_eta",
    description="Fechamento do dia: Gold em lote, modelo e pacote para a AWS",
    start_date=datetime(2026, 12, 1),
    schedule=None,      # por enquanto so roda quando voce clica em Trigger
    catchup=False,
    default_args=default_args,
    tags=["eta", "fechamento"],
) as dag:

    parar_streaming = BashOperator(
        task_id="parar_streaming",
        bash_command="docker compose stop spark-streaming",
        cwd=PROJETO,
    )

    gold_segmentos = BashOperator(
        task_id="gold_segmentos",
        bash_command="docker compose --profile batch run --rm -T spark-batch",
        cwd=PROJETO,
    )

    gold_previsoes = BashOperator(
        task_id="gold_previsoes",
        bash_command=(
            "docker compose --profile batch run --rm -T spark-batch "
            "/opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1200m "
            "/app/jobs/gold_pred_batch.py"
        ),
        cwd=PROJETO,
    )

    treinar_modelo = BashOperator(
        task_id="treinar_modelo",
        bash_command="docker compose run --rm -T tools python scripts/train_eta.py",
        cwd=PROJETO,
    )

    empacotar_gold = BashOperator(
        task_id="empacotar_gold",
        bash_command=(
            f"tar -czf {SAIDA_TGZ} -C data/gold segment_travel_times prediction_vs_actual_batch "
            f"&& ls -lh {SAIDA_TGZ}"
        ),
        cwd=PROJETO,
    )

    desligar_tudo = BashOperator(
        task_id="desligar_tudo",
        bash_command="docker compose stop",
        cwd=PROJETO,
        trigger_rule="all_done",  # desliga mesmo se algo antes falhar
    )

    parar_streaming >> gold_segmentos >> gold_previsoes >> treinar_modelo >> empacotar_gold >> desligar_tudo
