import warnings
warnings.filterwarnings("ignore", category=RuntimeWarning)

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import json
import os
import oracledb

# ============================================================
# CONFIGURAÇÕES DA DAG
# ============================================================
default_args = {
    'owner': 'astrafarm',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    dag_id='astrafarm_pipeline',
    default_args=default_args,
    description='Pipeline de dados do ASTRAFARM - Agricultura Espacial',
    schedule='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
)

# ============================================================
# TAREFA 0: CRIAR TABELA SE NÃO EXISTIR
# Verifica e cria a tabela ASTRAFARM_SENSORES no Oracle
# ============================================================
def criar_tabela_se_nao_existe():
    print("🔧 VERIFICANDO/CRIANDO TABELA ASTRAFARM_SENSORES...")
    
    try:
        # Conectar no Oracle FIAP
        conn = oracledb.connect(
            user="rm98036",     
            password="191004",   
            dsn="oracle.fiap.com.br:1521/ORCL"
        )
        cursor = conn.cursor()
        
        # Verificar se a tabela existe
        try:
            cursor.execute("SELECT COUNT(*) FROM ASTRAFARM_SENSORES WHERE ROWNUM = 1")
            cursor.fetchone()
            print("✅ Tabela ASTRAFARM_SENSORES já existe!")
        except oracledb.DatabaseError as e:
            # Tabela não existe, criar
            if "ORA-00942" in str(e):  # ORA-00942: table or view does not exist
                print("📋 Criando tabela ASTRAFARM_SENSORES...")
                
                create_table_sql = """
                CREATE TABLE ASTRAFARM_SENSORES (
                    ID NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    TIMESTAMP_LEITURA TIMESTAMP,
                    TEMPERATURA NUMBER(5,2),
                    UMIDADE NUMBER(5,2),
                    LUMINOSIDADE NUMBER(10,2),
                    CONSUMO_AGUA_LITROS NUMBER(10,2),
                    CONSUMO_ENERGIA_KWH NUMBER(10,2),
                    PH_SOLO NUMBER(4,2),
                    CO2_PPM NUMBER(10,2),
                    STATUS_PLANTA VARCHAR2(20),
                    NIVEL_RISCO VARCHAR2(20),
                    DATA_PROCESSAMENTO TIMESTAMP
                )
                """
                cursor.execute(create_table_sql)
                conn.commit()
                print("✅ Tabela ASTRAFARM_SENSORES criada com sucesso!")
            else:
                raise
        
        cursor.close()
        conn.close()
        
    except Exception as e:
        print(f"❌ Erro ao verificar/criar tabela: {str(e)}")
        raise

# ============================================================
# TAREFA 1: EXTRAIR DADOS
# Simula dados de sensores de uma estufa espacial
# ============================================================
def extrair_dados():
    import random

    print("🌍 INICIANDO EXTRAÇÃO DE DADOS...")

    registros = []
    for i in range(1000):  # 1000 leituras
        registro = {
            "id": i + 1,
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "temperatura": round(random.uniform(18.0, 30.0), 2),
            "umidade": round(random.uniform(40.0, 90.0), 2),
            "luminosidade": round(random.uniform(500, 1200), 2),
            "consumo_agua_litros": round(random.uniform(1.0, 5.0), 2),
            "consumo_energia_kwh": round(random.uniform(100, 300), 2),
            "ph_solo": round(random.uniform(5.5, 7.5), 2),
            "co2_ppm": round(random.uniform(350, 600), 2),
            "status_planta": random.choice(["saudavel", "atencao", "critico"])
        }
        registros.append(registro)

    # Salvar como arquivo temporário
    os.makedirs('/tmp/astrafarm', exist_ok=True)
    with open('/tmp/astrafarm/dados_brutos.json', 'w') as f:
        json.dump(registros, f)

    print(f"✅ {len(registros)} registros extraídos com sucesso!")

# ============================================================
# TAREFA 2: TRANSFORMAR DADOS
# Limpa, padroniza e filtra os dados
# ============================================================
def transformar_dados():
    print("🔄 INICIANDO TRANSFORMAÇÃO...")

    # Ler dados brutos
    with open('/tmp/astrafarm/dados_brutos.json', 'r') as f:
        registros = json.load(f)

    df = pd.DataFrame(registros)

    print(f"📊 Registros antes da limpeza: {len(df)}")

    # 1. Remover valores nulos
    df = df.dropna()

    # 2. Remover duplicatas
    df = df.drop_duplicates()

    # 3. Filtrar valores impossíveis (temperatura negativa, etc)
    df = df[df['temperatura'] > 0]
    df = df[df['umidade'].between(0, 100)]
    df = df[df['ph_solo'].between(0, 14)]

    # 4. Padronizar coluna de status
    df['status_planta'] = df['status_planta'].str.upper()

    # 5. Adicionar coluna de risco
    def calcular_risco(row):
        if row['temperatura'] > 28 or row['umidade'] < 45:
            return 'ALTO'
        elif row['temperatura'] > 25 or row['umidade'] < 60:
            return 'MEDIO'
        else:
            return 'BAIXO'

    df['nivel_risco'] = df.apply(calcular_risco, axis=1)

    # 6. Adicionar data de processamento
    df['data_processamento'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print(f"📊 Registros após limpeza: {len(df)}")

    # Salvar dados transformados
    df.to_csv('/tmp/astrafarm/dados_transformados.csv', index=False)
    print("✅ Transformação concluída!")

# ============================================================
# TAREFA 3: CARREGAR NO ORACLE
# ============================================================
def carregar_oracle():
    print("📦 INICIANDO CARGA NO ORACLE...")

    df = pd.read_csv('/tmp/astrafarm/dados_transformados.csv')

    # Conectar no Oracle FIAP
    conn = oracledb.connect(
        user="rm98036",     
        password="191004",   
        dsn="oracle.fiap.com.br:1521/ORCL"
    )
    print("🔗 Conexão com Oracle estabelecida!")

    cursor = conn.cursor()

    # Inserir cada linha
    for _, row in df.iterrows():
        cursor.execute("""
            INSERT INTO astrafarm_sensores (
                timestamp_leitura,
                temperatura,
                umidade,
                luminosidade,
                consumo_agua_litros,
                consumo_energia_kwh,
                ph_solo,
                co2_ppm,
                status_planta,
                nivel_risco,
                data_processamento
            ) VALUES (
                TO_TIMESTAMP(:1, 'YYYY-MM-DD HH24:MI:SS'),
                :2, :3, :4, :5, :6, :7, :8, :9, :10,
                TO_TIMESTAMP(:11, 'YYYY-MM-DD HH24:MI:SS')
            )
        """, (
            row['timestamp'],
            row['temperatura'],
            row['umidade'],
            row['luminosidade'],
            row['consumo_agua_litros'],
            row['consumo_energia_kwh'],
            row['ph_solo'],
            row['co2_ppm'],
            row['status_planta'],
            row['nivel_risco'],
            row['data_processamento']
        ))

    conn.commit()
    cursor.close()
    conn.close()

    print(f"✅ {len(df)} registros inseridos no Oracle!")

# ============================================================
# DEFINIÇÃO DAS TAREFAS
# ============================================================
task_criar_tabela = PythonOperator(
    task_id='criar_tabela',
    python_callable=criar_tabela_se_nao_existe,
    dag=dag,
)

task_extrair = PythonOperator(
    task_id='extrair_dados',
    python_callable=extrair_dados,
    dag=dag,
)

task_transformar = PythonOperator(
    task_id='transformar_dados',
    python_callable=transformar_dados,
    dag=dag,
)

task_carregar = PythonOperator(
    task_id='carregar_oracle',
    python_callable=carregar_oracle,
    dag=dag,
)

# ============================================================
# DEPENDÊNCIAS (ordem de execução)
# ============================================================
task_criar_tabela >> task_extrair >> task_transformar >> task_carregar

if __name__ == "__main__":
    print("Executando teste local...")

    criar_tabela_se_nao_existe()
    extrair_dados()
    transformar_dados()
    carregar_oracle()