"""DAG quotidien PayTanja : Bronze -> Silver -> contrôle qualité (bloquant) -> Gold."""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

SPARK = ("cd /app/batch && /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g "
         "--packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 "
         "--conf spark.jars.ivy=/ivy ")
JOUR = "{{ params.jour }}"

with DAG(
    dag_id="paytanja_batch_quotidien",
    description="Bronze -> Silver -> contrôle qualité -> Gold (Iceberg)",
    schedule="0 2 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    params={"jour": Param("tous", type="string",
                          description="AAAA-MM-JJ, ou « tous » pour tous les jours présents dans Bronze")},
    tags=["paytanja"],
) as dag:
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=SPARK + "bronze_to_silver.py --jour '" + JOUR + "'")
    controle_qualite = BashOperator(
        task_id="controle_qualite",
        bash_command=SPARK + "controle_qualite.py --jour '" + JOUR + "'")
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=SPARK + "silver_to_gold.py --jour '" + JOUR + "'")

    bronze_to_silver >> controle_qualite >> silver_to_gold
