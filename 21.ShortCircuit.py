import pendulum #importante para timezone
import random
from airflow import DAG
from datetime import timedelta
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator,get_current_context
from airflow.providers.standard.operators.python import ShortCircuitOperator

with DAG(
    dag_id="shortCircuit",
    description="Teste de short circuit",
    schedule=None,
    start_date=pendulum.datetime(2025,1,1,tz="America/Sao_Paulo"),
    catchup=False,
    tags=["args","exemplo pratico"]

) as dag:
    
    def geraqualidade() -> int:
        return random.randint(1,100)
    
    gerar_qualidade=PythonOperator(
        task_id='gerarqualidade',
        python_callable=geraqualidade
    )

    def avalia_qualidade() -> bool:
        ctx=get_current_context()
        qualidade=ctx['ti'].xcom_pull(task_ids='gerarqualidade')
        return int(qualidade) >= 70
    

    ShortCircuit=ShortCircuitOperator(
        task_id='Short_Circuit',
        python_callable=avalia_qualidade

    )
    
    processa = BashOperator(task_id='processa',bash_command="echo Processado qualidade boa")
    finaliza = BashOperator(task_id='finaliza',bash_command="echo Finalizado qualidade boa")
    
    gerar_qualidade >> ShortCircuit >> processa >> finaliza