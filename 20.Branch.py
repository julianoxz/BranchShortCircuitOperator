import pendulum #importante para timezone
import random
from airflow import DAG
from datetime import timedelta
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator,get_current_context
from airflow.providers.standard.operators.python import BranchPythonOperator

with DAG(
    dag_id="branchtest",
    description="Teste de Branch",
    schedule=None,
    start_date=pendulum.datetime(2025,1,1,tz="America/Sao_Paulo"),
    catchup=False,
    tags=["args","exemplo pratico"]

) as dag:
    
    def gera_num_aleatorio():
        return random.randint(1,100)
    
    gera_num_aleatorio_task=PythonOperator(
        task_id='geranumaleatoriotask',
        python_callable=gera_num_aleatorio 
        )
    
    def avaliaNumeroAleatorio():
        ctx=get_current_context()
        numero=ctx['ti'].xcom_pull(task_ids='geranumaleatoriotask')
        if numero % 2 == 0: 
            return "par_task"
        else:
            return "impar_task"
    
    branchTask=BranchPythonOperator(
        task_id='branch_task',
        python_callable=avaliaNumeroAleatorio

    )

    par_task = BashOperator(task_id='par_task', bash_command = 'echo Numero par')
    impar_task = BashOperator(task_id='impar_task', bash_command = 'echo Numero impar')

    gera_num_aleatorio_task >> branchTask 
    branchTask >> [ par_task, impar_task ]