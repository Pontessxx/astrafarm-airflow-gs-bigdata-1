# **Integrantes:**

* Henrique Pontes Oliveira - RM98036
* Pedro Henrique Paladino - RM551180
* Gabriel Diegues Figueiredo Rocha - RM550788

# ASTRAFARM Airflow

Este projeto é uma pipeline de dados construída com Apache Airflow. A DAG principal (`dags/astrafarm_dag.py`) simula sensores de uma estufa espacial, transforma os dados e carrega os resultados em um banco de dados Oracle.

## Para que serve

A ideia do projeto é automatizar o processo de:

- extrair dados simulados de sensores (temperatura, umidade, luminosidade, consumo de água e energia, pH, CO2 e status da planta);
- transformar e limpar esses dados;
- carregar os dados processados em uma tabela Oracle chamada `ASTRAFARM_SENSORES`.

## Estrutura do projeto

- `dags/astrafarm_dag.py`: define a DAG do Airflow e as tarefas de extração, transformação, carga e criação da tabela;
- `docker-compose.yml`: define os serviços do Airflow e do PostgreSQL usados para orquestração;
- `logs/`: diretório de logs do Airflow;
- `dags/`: diretório onde a DAG é lida pelo Airflow.

## Como rodar

No diretório do projeto, execute:

```bash
docker compose up -d
```

Se o seu Docker ainda usar o comando antigo:

```bash
docker-compose up -d
```

Depois, abra a interface do Airflow em:

```text
http://localhost:8080
```

### Usuário padrão

O `docker-compose.yml` já configura um usuário padrão para o Airflow:

- usuário: `admin`
- senha: `admin`

### Como criar outro usuário

Se quiser criar um usuário diferente pelo Docker, use:

```bash
docker compose exec airflow-webserver airflow users create \
  --username meu_usuario \
  --firstname Meu \
  --lastname Usuario \
  --role Admin \
  --email meu@email.com
```

## Configuração do projeto

No `docker-compose.yml`: 

- `postgres`: banco de dados do Airflow;
- `airflow-webserver`: interface web do Airflow;
- `airflow-scheduler`: agendador das DAGs;
- `./dags` é montado em `/opt/airflow/dags`;
- `./logs` é montado em `/opt/airflow/logs`.

No `dags/astrafarm_dag.py`:

- a conexão Oracle está definida com `user`, `password` e `dsn`;
- há uma função que verifica se a tabela `ASTRAFARM_SENSORES` existe e a cria se necessário;
- as tarefas do Airflow são executadas na ordem:
  1. criação da tabela;
  2. extração dos dados;
  3. transformação dos dados;
  4. carga no Oracle.

## Sobre `simple_auth_manager_passwords.json.generated`

Esse arquivo aparece quando o Airflow está configurado para usar o `SimpleAuthManager`. No seu setup atual com Docker, o usuário é criado diretamente pelas variáveis de ambiente, então você não precisa usar esse arquivo.

Se estiver usando o Airflow fora do Docker e quiser ver as credenciais geradas pelo `SimpleAuthManager`, pode usar:

```bash
cat ~/airflow/simple_auth_manager_passwords.json.generated
```

Mas, novamente, no projeto atual isso não é necessário.

## Usando WSL para rodar Airflow no Windows

Se você estiver no Windows e quiser evitar avisos e limitações de compatibilidade, use o WSL2 (Windows Subsystem for Linux 2).

1. Abra o PowerShell como administrador e instale o WSL:

```powershell
wsl --install -d Ubuntu
```

2. Abra o Ubuntu pelo menu iniciar.
3. Dentro do Ubuntu, atualize e instale dependências:

```bash
sudo apt update
sudo apt install -y python3 python3-venv python3-pip docker.io
```

4. Crie um diretório de trabalho ou acesse o código pelo caminho montado do Windows:

```bash
cd /mnt/c/Users/Henrique/Downloads/astrafarm-airflow/astrafarm-airflow
```

5. Rode o projeto com Docker Compose:

```bash
docker compose up -d
```

6. Acesse o Airflow em:

```text
http://localhost:8080
```

### Benefícios do WSL

- Ambiente Linux compatível com Airflow;
- Menos problemas com dependências do Windows;
- Melhor experiência de execução e desenvolvimento.

## Como encontrar a sua DAG no Airflow

Depois de subir o Docker, abra o Airflow em `http://localhost:8080`.

No painel do Airflow:

1. Clique em `DAGs` no menu superior.
2. Procure pela DAG `astrafarm_pipeline` na lista.
3. Clique no nome da DAG para abrir a página de detalhes.
4. Na página da DAG, você verá:
   - o gráfico de dependências;
   - os últimos runs;
   - o histórico de execução;
   - botões para ativar/desativar e executar manualmente a DAG.

### Verificando se a DAG está ativa

- `Status`: `On` significa que a DAG está pronta para ser executada automaticamente.
- `Last Run`: mostra quando ela foi executada pela última vez.
- `Tree`, `Graph`, `Task Duration`: ajudam a visualizar se as tarefas rodaram corretamente.
