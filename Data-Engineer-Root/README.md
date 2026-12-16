# 🚌 ETA São Paulo — Pipeline de dados em tempo real dos ônibus de SP

> **Quanto tempo o ônibus demora de verdade? E dá para confiar na previsão de chegada?**
> Este projeto coleta, em tempo real, a posição de todos os ônibus de São Paulo, organiza os dados em camadas, compara a previsão oficial com a chegada real e mostra a cidade "respirando" num mapa animado.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.8-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Athena-FF9900?logo=amazonwebservices&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

<p align="center">
  <img src="docs/sao_paulo_respirando_capa.png" alt="Mapa de hexágonos com a velocidade média dos ônibus em São Paulo" width="420">
</p>

> 🎬 **Vídeo do resultado:** [`docs/sao_paulo_respirando_legendado.mp4`](docs/sao_paulo_respirando_legendado.mp4)

---

## 📑 Sumário

1. [🎯 O problema](#-o-problema)
2. [📊 Resultados](#-resultados)
3. [🏗️ Arquitetura](#️-arquitetura)
4. [🧰 Tecnologias](#-tecnologias)
5. [🧠 Decisões técnicas (e por quê)](#-decisões-técnicas-e-por-quê)
6. [📁 Estrutura do projeto](#-estrutura-do-projeto)
7. [🚀 Manual de uso: rodando do zero](#-manual-de-uso-rodando-do-zero)
8. [📅 Rotina do dia a dia](#-rotina-do-dia-a-dia)
9. [🌬️ Orquestração com Airflow](#️-orquestração-com-airflow)
10. [☁️ Enviando para a AWS](#️-enviando-para-a-aws)
11. [🗺️ Gerando o mapa animado](#️-gerando-o-mapa-animado)
12. [🔍 Scripts de diagnóstico](#-scripts-de-diagnóstico)
13. [🛠️ Problemas comuns](#️-problemas-comuns)
14. [⚠️ Limitações](#️-limitações)
15. [🔭 Próximos passos](#-próximos-passos)

---

## 🎯 O problema

São Paulo tem **mais de 10 mil ônibus circulando ao mesmo tempo**. A SPTrans publica, pela API **Olho Vivo**, a posição de cada um e uma previsão de chegada nas paradas. Duas perguntas guiaram o projeto:

- ⏱️ **Quanto tempo o ônibus leva de verdade** entre uma parada e outra?
- 🎯 **Quanto a previsão oficial erra**, e em que situações ela erra mais?

Para responder, construí um pipeline de dados em tempo real que coleta, organiza, cruza e analisa esses dados.

---

## 📊 Resultados

| 🔢 Indicador | Valor |
|---|---|
| 🚌 Ônibus monitorados ao mesmo tempo | **~10.400** (cidade inteira, 1 consulta por minuto) |
| 📍 Pontos de GPS processados (Silver) | **~3,9 milhões** |
| 🛣️ Trechos entre paradas na tabela de treino | **19.848** |
| 🔁 Previsões comparadas com a chegada real | **1.393** |
| 🐢 Velocidade média dos ônibus (tarde de 14/12) | **abaixo de 10 km/h** (entre 8,8 e 9,5 km/h) |

### 🎯 Erro da previsão oficial da SPTrans

Quanto mais longe a chegada, maior o erro. Valores calculados no Spark e confirmados com SQL no **AWS Athena**:

| Antecedência da previsão | Pares | Erro médio |
|---|---:|---:|
| 0 a 5 min | 579 | **1,11 min** |
| 5 a 10 min | 201 | 2,30 min |
| 10 a 20 min | 276 | 3,84 min |
| 20 a 40 min | 239 | 6,86 min |
| 40 a 90 min | 98 | **8,41 min** |

📌 Na mediana, a previsão oficial é **otimista**: o ônibus costuma chegar **depois** do horário previsto.

### 🤖 Modelo de tempo de trecho

Um modelo de *gradient boosting* (scikit-learn) prevê o tempo de cada trecho entre duas paradas, comparado a uma **régua simples**: a mediana histórica daquele trecho.

| | Erro médio | 90% dos trechos erram até |
|---|---:|---:|
| 📏 Régua (mediana histórica) | 35,0 s | 80,0 s |
| 🤖 Modelo | **34,7 s** | **72,1 s** |

💡 **Conclusão honesta:** com mais dados, a mediana do trecho virou uma régua forte. Na média, o modelo praticamente **empata**, mas erra uns **10% menos nos piores casos**. A melhoria mais promissora seria adicionar variáveis do "agora", como o atraso do ônibus nos trechos anteriores.

### 🗺️ São Paulo respirando

O mapa animado mostra uma tarde (**14/12, das 16:40 às 20:00**) com **1.625 hexágonos de 500 m**, coloridos pela velocidade média dos ônibus a cada 5 minutos. Às **18:00** dá para ver a cidade desacelerar: a média cai de **~9,4 para ~8,8 km/h** no horário de pico.

---

## 🏗️ Arquitetura

```mermaid
flowchart LR
    API[🛰️ API Olho Vivo<br/>SPTrans] --> P1[🐍 Produtor<br/>posição da cidade]
    API --> P2[🐍 Produtor<br/>previsões]
    OM[🌦️ Open-Meteo] --> P3[🐍 Produtor<br/>clima]
    P1 & P2 & P3 --> K[(📨 Kafka<br/>3 tópicos)]
    K --> S[⚡ Spark Structured Streaming]
    S --> B[🥉 Bronze<br/>cópia fiel]
    S --> SV[🥈 Silver<br/>posição, previsão,<br/>clima, chegadas]
    SV --> AF{{🌬️ Airflow<br/>fechamento do dia}}
    AF --> G[🥇 Gold em lote<br/>trechos + previsão x real]
    AF --> M[🤖 Modelo de ETA]
    G --> S3[(☁️ AWS S3)]
    S3 --> ATH[🔎 Athena<br/>SQL]
    SV --> MAP[🗺️ Mapa animado]
```

### 🥉🥈🥇 As camadas

| Camada | O que guarda | Como é gerada |
|---|---|---|
| 🥉 **Bronze** | Tudo como chegou do Kafka, para reprocessar | Streaming |
| 🥈 **Silver** | Dados limpos e sem duplicados: 1 linha por ônibus, previsão ou leitura de clima, e as chegadas reais detectadas | Streaming |
| 🥇 **Gold** | `segment_travel_times` (tempo de cada trecho) e `prediction_vs_actual_batch` (previsão x chegada real) | Lote (Airflow) |
| 🪦 **Dead letter** | Linhas descartadas, com o motivo | Streaming |

---

## 🧰 Tecnologias

| Ferramenta | Papel no projeto |
|---|---|
| 🐍 **Python** | Produtores, scripts, modelo |
| 📨 **Apache Kafka 3.8** (KRaft) | Fila de eventos: separa a coleta do processamento e guarda 24 h para reprocessar |
| ⚡ **Apache Spark 3.5** | Streaming (Bronze e Silver) e lote (Gold) |
| 🌬️ **Apache Airflow 3.4** | Orquestra o fechamento do dia (DAG com 6 tarefas) |
| 🐳 **Docker Compose** | Sobe Kafka, produtores e Spark com um comando |
| ☁️ **AWS S3 + Glue Catalog + Athena** | Data lake na nuvem, consultável com SQL |
| 🗺️ **GTFS da SPTrans** | Paradas e ordem das paradas de cada linha |
| 🤖 **scikit-learn** | Modelo de tempo de trecho |
| 📈 **Matplotlib + FFmpeg** | Mapa animado |

---

## 🧠 Decisões técnicas (e por quê)

Cada decisão abaixo veio de um problema real encontrado durante o projeto.

- 📨 **Kafka entre a API e o Spark.** Se o Spark cair ou ficar lento, os eventos continuam guardados na fila. A retenção é de **24 h**, o que permite reprocessar.
- 🏙️ **Uma chamada para a cidade inteira.** O endpoint `/Posicao` devolve todos os ônibus de uma vez (~1,25 MB). Como isso passa do limite padrão de mensagem do Kafka (~1 MB), o produtor **divide a resposta em 1 evento por linha**, no mesmo formato que o Spark já lia.
- 🚀 **Limites de leitura maiores no Spark.** O Bronze chegou a ficar **14 horas atrasado**, porque lia no máximo 2.000 mensagens por rodada contra ~2.000 por minuto de entrada. Subi para 20.000 (Bronze) e 10.000 (Silver de posição), e o atraso caiu para ~1,5 min.
- 🗺️ **Paradas a partir do GTFS.** A API só lista paradas de **corredores**. O `stop_id` do GTFS é o mesmo código (`cp`) da API, então o GTFS completa as paradas de todas as linhas.
- 🎯 **Janela de casamento entre previsão e chegada (-15/+20 min).** Sem ela, uma previsão casava com a **passagem seguinte** do mesmo ônibus (~80 min depois) e gerava erros falsos de -80 min.
- 🥇 **Gold em lote, e não em streaming.** O join em streaming precisava guardar estado na memória e o Spark não conseguia limpar esse estado (aviso `Cannot evaluate expression: predicted_ts`). Em lote não há estado, e o resultado ficou mais completo (1.393 pares contra 532).
- 🌬️ **Airflow `standalone` no WSL.** O notebook tem 8 GB de RAM. A versão completa do Airflow não cabia junto com o resto, então ele roda no modo mais leve e só na hora do fechamento.

---

## 📁 Estrutura do projeto

```text
Data-Engineer-Root/
├── 🐳 docker-compose.yml        # Kafka, produtores, Spark e ferramentas
├── 🐳 Dockerfile                # Imagem Python dos produtores e scripts
├── 📄 requirements.txt
├── 🔐 .env.example              # Modelo das variáveis (copie para .env)
├── airflow/
│   └── dags/
│       └── fechamento_eta.py    # 🌬️ DAG do fechamento do dia
├── common/                      # Cliente da API, Kafka, settings
├── config/
│   └── region.json              # Região, linhas e pontos de clima
├── producers/
│   └── run.py                   # positions | positions_city | predictions | weather
├── spark/jobs/
│   ├── streaming_main.py        # ⚡ Streaming: Bronze e Silver
│   ├── transforms.py            # Regras de limpeza, chegadas e casamento
│   ├── schemas.py
│   ├── gold_batch.py            # 🥇 Gold: tempo de cada trecho
│   └── gold_pred_batch.py       # 🥇 Gold: previsão x chegada real
├── scripts/                     # Descoberta, diagnóstico, modelo, mapa, AWS
├── tests/
└── data/                        # 🚫 Gerado pelo pipeline (fora do Git)
    ├── raw/                     # GTFS
    ├── reference/               # lines.json, stops.jsonl
    ├── bronze/ silver/ gold/ dead_letter/
    ├── models/                  # Modelo treinado
    └── exports/                 # CSV do mapa
```

---

## 🚀 Manual de uso: rodando do zero

### ✅ Pré-requisitos

| Item | Observação |
|---|---|
| 💻 Windows 10/11 com **WSL2** e **Ubuntu** | Necessário para o Airflow |
| 🐳 **Docker Desktop** | Com a integração WSL ligada para o Ubuntu |
| 🧠 **8 GB de RAM** ou mais | Com 8 GB funciona, mas apertado |
| 💾 ~15 GB livres em disco | Para imagens Docker e dados |
| 🔑 **Token da API Olho Vivo** | Gratuito, no portal de desenvolvedores da SPTrans |
| ☁️ Conta AWS *(opcional)* | Só para a etapa de nuvem |

> ⚠️ **Não coloque o projeto dentro do OneDrive.** O Spark grava milhares de arquivos pequenos, e o OneDrive tenta sincronizar todos, travando o computador. Use algo como `C:\ETA_Project`.

### 1️⃣ Clonar o projeto

```powershell
cd C:\
git clone <url-deste-repositorio> ETA_Project
cd C:\ETA_Project\Data-Engineer-Root
```

### 2️⃣ Pegar o token da SPTrans 🔑

1. Crie uma conta no portal de desenvolvedores da SPTrans e confirme pelo e-mail.
2. Em **Meus Aplicativos**, crie um aplicativo e copie a **Chave**.
3. A chave pode levar algumas horas para ser liberada.

### 3️⃣ Configurar o `.env` 🔐

```powershell
Copy-Item .env.example .env
```

Abra o `.env` e preencha:

```ini
SPTRANS_TOKEN=cole_sua_chave_aqui
POSITIONS_INTERVAL_S=60
```

> 🔒 O `.env` está no `.gitignore`. **Nunca** suba esse arquivo nem cole o token em lugar público.

### 4️⃣ Baixar o GTFS 🗺️

Baixe o GTFS da SPTrans e copie **só estes 3 arquivos** para `data\raw\`:

```text
stops.txt   stop_times.txt   trips.txt
```

### 5️⃣ Subir o Kafka e testar 📨

```powershell
docker compose up -d kafka kafka-init
docker compose ps
```

✅ Esperado: `kafka` como `healthy` e `kafka-init` como `Exited (0)`.

### 6️⃣ Descobrir as linhas e gerar as paradas 🚏

```powershell
docker compose build tools
docker compose run --rm tools python scripts/discover_region.py
docker compose run --rm tools python scripts/build_stops_from_gtfs.py
```

✅ Esperado: `lines.json` e `stops.jsonl` em `data\reference\`.

### 7️⃣ Ligar a coleta e o streaming ⚡

```powershell
docker compose up -d
```

Confira se o Spark subiu:

```powershell
docker compose logs spark-streaming | Select-String -Pattern "Streaming no ar|ERROR" | Select-Object -Last 3
```

✅ Esperado: `Streaming no ar. Queries: [...]` com **5 consultas**.

### 8️⃣ Conferir se os dados estão chegando 🔍

Espere uns 10 minutos e rode:

```powershell
docker compose run --rm tools python scripts/inspect_lake.py
```

✅ Na seção **SILVER**, `positions` deve estar com o dado mais recente a poucos minutos atrás.

---

## 📅 Rotina do dia a dia

```mermaid
flowchart LR
    A[▶️ Ligar tudo<br/>docker compose up -d] --> B[⏳ Coletar<br/>algumas horas]
    B --> C[🌬️ Rodar a DAG<br/>no Airflow]
    C --> D[📦 Pacote<br/>gold_upload.tgz]
    D --> E[☁️ Enviar para a AWS<br/>CloudShell]
    E --> F[🔎 Consultar<br/>no Athena]
```

### 💡 Dicas para coletar por várias horas

| Cuidado | Como fazer |
|---|---|
| 😴 Notebook não pode suspender | `powercfg /change standby-timeout-ac 0` (deixe na tomada) |
| 🐳 Não feche o Docker Desktop | Fechar o Docker para toda a coleta |
| 🔁 Depois, volte a suspensão | `powercfg /change standby-timeout-ac 30` |

### 🛑 Para desligar

```powershell
docker compose stop
```

> ⚠️ **Nunca use `docker compose down -v`.** O `-v` apaga o volume do Kafka.

---

## 🌬️ Orquestração com Airflow

O fechamento do dia é uma **DAG com 6 tarefas** em sequência:

| # | Tarefa | O que faz |
|---|---|---|
| 1 | `parar_streaming` | Para o Spark do streaming, para liberar memória |
| 2 | `gold_segmentos` | Roda o `gold_batch.py` (tempo de cada trecho) |
| 3 | `gold_previsoes` | Roda o `gold_pred_batch.py` (previsão x chegada) |
| 4 | `treinar_modelo` | Roda o `train_eta.py` |
| 5 | `empacotar_gold` | Gera o `gold_upload.tgz` na pasta Downloads |
| 6 | `desligar_tudo` | `docker compose stop`, **mesmo se algo falhar antes** |

🔁 Cada tarefa tenta de novo **1 vez**, 2 minutos depois, se falhar.

### ⚙️ Instalação (uma vez só)

O Airflow não roda direto no Windows, então ele vai no **Ubuntu do WSL**.

**1. Ligue a integração do Docker com o Ubuntu:** Docker Desktop → ⚙️ Settings → **Resources** → **WSL integration** → ative o **Ubuntu** → **Apply & restart**.

**2. No Ubuntu** (no PowerShell, digite `wsl`), crie o ambiente e instale:

```bash
sudo apt update && sudo apt install -y python3-venv
python3 -m venv ~/airflow-env
source ~/airflow-env/bin/activate
pip install --upgrade pip
AIRFLOW_VERSION=3.4.1
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```

**3. Copie a DAG** do projeto para a pasta do Airflow:

```bash
mkdir -p ~/airflow/dags
cp /mnt/c/ETA_Project/Data-Engineer-Root/airflow/dags/fechamento_eta.py ~/airflow/dags/
```

> 📝 A DAG usa os caminhos `C:\ETA_Project\Data-Engineer-Root` e `C:\Users\EcomTech\Downloads`. Se os seus forem diferentes, ajuste as variáveis `PROJETO` e `SAIDA_TGZ` no topo do arquivo.

### ▶️ Rodando

**Terminal 1** (deixe aberto, é o servidor):

```bash
source ~/airflow-env/bin/activate && airflow standalone
```

1. Abra **http://localhost:8080**.
2. Entre com o usuário `admin`. A senha fica em:
   ```bash
   cat ~/airflow/simple_auth_manager_passwords.json.generated
   ```
3. Em **Dags**, abra `fechamento_eta`, **ligue a chave** e clique em **▶ Trigger**.

✅ As 6 caixinhas devem ficar verdes. Para desligar o Airflow, aperte **Ctrl+C** no terminal 1.

> 💡 O `kafka-ui` também usa a porta **8080**. Não ligue os dois ao mesmo tempo.

---

## ☁️ Enviando para a AWS

### 💰 Custo

A conta usada está no **plano gratuito** da AWS, com créditos e **sem cobrança** enquanto não mudar para o plano pago. O projeto usa só S3 (alguns MB) e Athena (cada consulta lê poucos KB).

> ⚠️ Não crie serviços que cobram por hora (EC2, NAT Gateway, load balancer) e não clique em **Atualizar** o plano sem saber o que está fazendo.

### 🪣 Configuração inicial (uma vez só)

1. Crie um bucket no **S3** (ex.: `eta-sp-<seu-nome>`), com **acesso público bloqueado**.
2. No **Athena**, defina o local dos resultados em `s3://<seu-bucket>/athena-results/`.
3. Crie o banco e as tabelas:

```sql
CREATE DATABASE IF NOT EXISTS eta_sp;
```

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS eta_sp.segment_travel_times (
  line_code bigint, vehicle_id string, from_stop bigint, to_stop bigint,
  from_ts timestamp, arrival_ts timestamp, travel_s bigint, distance_m double,
  speed_kmh double, hour_local int, dow int, is_weekend boolean, is_peak boolean,
  segment_in_corridor boolean, precipitation_mm double, is_raining boolean,
  temperature_c double, weather_code int, wind_kmh double, weather_missing boolean
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://<seu-bucket>/gold/gold/segment_travel_times/';
```

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS eta_sp.prediction_vs_actual_batch (
  line_code bigint, vehicle_id string, stop_id bigint, stop_name string,
  observed_ts timestamp, predicted_ts timestamp, arrival_ts timestamp,
  in_corridor boolean, min_dist_m double, horizon_s bigint, official_error_s bigint
)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://<seu-bucket>/gold/gold/prediction_vs_actual_batch/';
```

> 📝 O caminho `gold/gold/` é intencional: é como os dados ficaram organizados no bucket.

### 📤 Envio depois de cada fechamento

O envio é feito pelo **AWS CloudShell**, que já está logado na conta. Assim o navegador não precisa listar centenas de arquivos (o que travava o notebook).

**1. No notebook** (se não usou a DAG, que já faz isso):

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\empacotar_gold.ps1
```

**2. No CloudShell:** **Actions → Upload file** e envie o `gold_upload.tgz` (pasta Downloads). Na primeira vez, envie também o `enviar_gold_s3.sh`.

**3. No CloudShell:**

```bash
bash enviar_gold_s3.sh
```

🛡️ O script **pula tabelas sem dados**, para o `--delete` nunca apagar o que já está no S3.

**4. No Athena**, um comando por vez:

```sql
MSCK REPAIR TABLE eta_sp.segment_travel_times;
```

```sql
SELECT dt, count(*) AS trechos FROM eta_sp.segment_travel_times GROUP BY dt ORDER BY dt;
```

✅ A soma deve bater com o `segment_travel_times: N linhas` que o fechamento mostrou.

---

## 🗺️ Gerando o mapa animado

1. Gere o CSV resumido (o script escolhe sozinho a tarde com mais dados):

```powershell
docker compose run --rm tools python scripts/export_mapa_tarde.py
```

2. O arquivo sai em `data\exports\mapa_tarde.csv`, com **hexágono × bloco de 5 min × velocidade média**.

| Parâmetro | Valor |
|---|---|
| ⬡ Tamanho do hexágono | 500 m |
| ⏱️ Intervalo | 5 minutos |
| 🧹 Filtros | velocidade até 80 km/h, intervalo de GPS entre 20 s e 5 min |
| 📏 Mínimo por hexágono | 3 medições |

O vídeo (`docs/`) foi gerado a partir desse CSV com Matplotlib e FFmpeg, com média móvel de 15 minutos para suavizar.

---

## 🔍 Scripts de diagnóstico

Todos **só leem** os dados e imprimem na tela. Rode com:

```powershell
docker compose run --rm tools python scripts/<nome>.py
```

| Script | Para que serve |
|---|---|
| `inspect_lake.py` | 📊 Linhas e atraso de cada camada (Bronze, Silver, Gold) |
| `inspect_gold.py` | 🎯 Erro da previsão por faixa de antecedência e piores pares |
| `inspect_segments.py` | 🛣️ Qualidade da tabela de treino (velocidades, horas, clima) |
| `count_events.py` | 📨 Quantos eventos no Kafka vieram com ônibus ou vazios |
| `inspect_predictions.py` | 🚏 De quais paradas vêm as previsões |
| `diagnose_lines.py` | 🚌 Quantas paradas cada linha tem na API |

> 💡 Ao criar ou alterar um script em `scripts/`, rode `docker compose build tools` antes. A imagem copia essa pasta na hora do build.

---

## 🛠️ Problemas comuns

| ❌ Sintoma | ✅ Solução |
|---|---|
| `no configuration file provided: not found` | O terminal está na pasta errada. Rode `Set-Location "C:\ETA_Project\Data-Engineer-Root"` |
| `failed to connect to the docker API` | O Docker Desktop está fechado. Abra e espere **Engine running** |
| `use: positions \| positions_city ...` em loop | Nome errado no `command` do compose. É `positions_city`, com **underline** |
| `can't open file '/app/scripts/...'` | Nome do arquivo diferente (ex.: `arquivo 1.py`) ou faltou o `docker compose build tools` |
| Bronze com horas de atraso | Confira se o `streaming_main.py` tem `BRONZE_MAX_OFFSETS = 20000` |
| `Cannot evaluate expression: predicted_ts` | Vem do Gold em streaming. Use o Gold em lote (`gold_pred_batch.py`) |
| Notebook travando no upload para o S3 | Não arraste pastas no navegador. Use o `gold_upload.tgz` + CloudShell |
| `Permission denied` ao extrair no CloudShell | Use o `enviar_gold_s3.sh`, que extrai com Python e corrige as permissões |
| Athena retorna 0 linhas | Confira o `LOCATION` da tabela (`gold/gold/...`) e rode `MSCK REPAIR TABLE` |
| `aws` não reconhecido no Windows | A CLI pode estar em `%LOCALAPPDATA%\Programs\Amazon\AWSCLIV2`. Adicione ao `Path` |
| Pouca memória para o Airflow | Feche o Edge, o Teams e o Docker Desktop. Desative o início automático deles |

---

## ⚠️ Limitações

- 🕐 **Poucas horas coletadas.** Faltam manhãs, o pico da manhã e fins de semana. Os resultados valem para os horários coletados.
- 🚏 **Previsão oficial só em parte das linhas.** A API só devolve previsão útil para algumas linhas. O Gold de previsão cobre 5 códigos de linha.
- 📡 **GPS a cada 60 segundos.** Um ônibus pode passar por uma parada entre duas leituras e não ser detectado.
- 🎯 **Erro um pouco otimista.** A janela de -15/+20 min descarta atrasos maiores que 20 min.
- 💻 **Tudo roda no notebook.** A coleta só acontece com ele ligado. Rodar na nuvem 24 h geraria custo por hora.
- ☁️ **Envio para a AWS é manual.** O login da AWS CLI no notebook não funcionou, então o envio passa pelo CloudShell.

---

## 🔭 Próximos passos

- [ ] 📅 Coletar um dia de semana inteiro e um fim de semana
- [ ] 🤖 Adicionar ao modelo variáveis do "agora" (atraso nos trechos anteriores)
- [ ] ☁️ Automatizar o envio para a AWS dentro da DAG
- [ ] ⏰ Agendar a DAG para rodar sozinha todo dia
- [ ] 📝 Relatório da tarde escrito por IA

---

## 👤 Autor

**Felipe Banciella**
📊 Dados e automação · 🎓 Análise e Desenvolvimento de Sistemas · ☁️ Azure Databricks Data Engineer Associate

📡 *Dados: API Olho Vivo (SPTrans) e Open-Meteo.*
