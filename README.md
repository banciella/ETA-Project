# 🚌 ETA São Paulo — Dados em tempo real dos ônibus de SP

> **Quanto tempo o ônibus demora de verdade? E dá para confiar na previsão de chegada?**
> Este repositório responde essas perguntas com dados reais da SPTrans e explora **duas formas de construir o mesmo projeto**: uma feita à mão, como um engenheiro de dados faria, e outra com **agentes de IA** gerando o código.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Athena-FF9900?logo=amazonwebservices&logoColor=white)
![Gemini](https://img.shields.io/badge/Google-Gemini-8E75B2?logo=googlegemini&logoColor=white)

<p align="center">
  <img src="Data-Engineer-Root/docs/sao_paulo_respirando_capa.png" alt="Mapa de hexágonos com a velocidade média dos ônibus em São Paulo" width="420">
</p>

> 🎬 **Vídeo do resultado:** [`Data-Engineer-Root/docs/sao_paulo_respirando_legendado.mp4`](https://github.com/user-attachments/assets/a294ffa4-6ef6-43a2-9162-baf5f832d229)

---

## 📑 Sumário

1. [🎯 O problema](#-o-problema)
2. [🧭 As duas formas de fazer o projeto](#-as-duas-formas-de-fazer-o-projeto)
3. [📊 Principais resultados](#-principais-resultados)
4. [🏗️ Arquitetura geral](#️-arquitetura-geral)
5. [📁 Estrutura do repositório](#-estrutura-do-repositório)
6. [🚀 Por onde começar](#-por-onde-começar)
7. [🗺️ Status do projeto](#️-status-do-projeto)
8. [👤 Autor](#-autor)

---

## 🎯 O problema

São Paulo tem **mais de 10 mil ônibus circulando ao mesmo tempo**. A SPTrans publica, pela API **Olho Vivo**, a posição de cada um e uma previsão de chegada nas paradas.

O projeto busca responder:

- ⏱️ **Quanto tempo o ônibus leva de verdade** entre uma parada e outra?
- 🎯 **Quanto a previsão oficial erra**, e em que situações ela erra mais?
- 🗺️ **Onde e quando a cidade trava?**

---

## 🧭 As duas formas de fazer o projeto

Este repositório tem duas partes, cada uma com o seu próprio README:

| | 🛠️ **Data-Engineer-Root** | 🤖 **Desenvolvimento com agentes de IA** |
|---|---|---|
| **A ideia** | Construir o pipeline à mão, decisão por decisão | Agentes de IA planejam, escrevem e revisam o código do pipeline |
| **Como funciona** | Produtores Python → Kafka → Spark → Airflow → AWS | Um orquestrador chama 3 agentes: 🏛️ Arquiteto, 👷 Engenheiro de Dados e 🔍 Revisor |
| **"Cérebro"** | — | Google Gemini |
| **Status** | ✅ **Completo e rodando** | 🚧 **Em desenvolvimento** |
| **Documentação** | [`Data-Engineer-Root/README.md`](Data-Engineer-Root/README.md) | README próprio da pasta |

### 🛠️ Parte 1: Data-Engineer-Root (completa)

O pipeline de ponta a ponta, construído e testado com dados reais:

- 📨 **Coleta em tempo real** da posição de todos os ônibus da cidade, das previsões de chegada e do clima.
- ⚡ **ETL em camadas** (Bronze, Silver e Gold) com Spark Structured Streaming e jobs em lote.
- 🌬️ **Orquestração** do fechamento do dia com uma DAG no Airflow.
- ☁️ **Data lake na AWS**, com os dados consultáveis por SQL no Athena.
- 🤖 **Modelo** de tempo de trecho comparado com uma régua simples.
- 🗺️ **Mapa animado** de São Paulo "respirando" numa tarde.

👉 Todos os detalhes, a arquitetura, as decisões técnicas e o **manual de uso passo a passo** estão no [README da pasta](Data-Engineer-Root/README.md).

### 🤖 Parte 2: Desenvolvimento com agentes de IA (em andamento)

A pergunta aqui é outra: **dá para agentes de IA construírem partes desse pipeline?**

| Agente | Papel |
|---|---|
| 🏛️ **Arquiteto** | Lê o projeto e a memória e devolve um plano em JSON, com os arquivos a criar |
| 👷 **Engenheiro de Dados** | Escreve cada arquivo do plano |
| 🔍 **Revisor** | Checa sintaxe e erros conhecidos e pede uma revisão ao Gemini. Se reprovar, o engenheiro tenta de novo |

🔒 **Regras de segurança garantidas pelo código, e não só pelo prompt:**

- Os agentes **leem** o projeto, mas só **escrevem** dentro de uma pasta `workspace/`. Uma pessoa revisa antes de levar o código para o projeto.
- Os agentes **não leem** o `.env` nem a pasta `.git`, e não conseguem escrever fora da área permitida.
- Uma **memória do projeto** (`project_memory.yaml`) guarda as convenções reais, como tópicos, bibliotecas e endereços, para os agentes não inventarem.

🚧 Essa parte ainda está em construção. O que ela já faz e o que falta estão no README próprio da pasta.

---

## 📊 Principais resultados

Resultados da **Parte 1**, com dados reais coletados em dezembro de 2026:

| 🔢 Indicador | Valor |
|---|---|
| 🚌 Ônibus monitorados ao mesmo tempo | **~10.400** |
| 📍 Pontos de GPS processados | **~3,9 milhões** |
| 🛣️ Trechos na tabela de treino | **19.848** |
| 🔁 Previsões comparadas com a chegada real | **1.393** |
| 🐢 Velocidade média dos ônibus (tarde de 14/12) | **abaixo de 10 km/h** |
| 🎯 Erro da previsão oficial, chegadas em até 5 min | **~1,1 min** |
| 🎯 Erro da previsão oficial, chegadas entre 40 e 90 min | **~8,4 min** |

💡 Na mediana, a previsão oficial é **otimista**: o ônibus costuma chegar **depois** do horário previsto. No horário de pico, a velocidade média da cidade cai de **~9,4 para ~8,8 km/h**.

---

## 🏗️ Arquitetura geral

```mermaid
flowchart LR
    API[🛰️ API Olho Vivo<br/>SPTrans] --> P[🐍 Produtores]
    OM[🌦️ Open-Meteo] --> P
    P --> K[(📨 Kafka)]
    K --> S[⚡ Spark<br/>Bronze e Silver]
    S --> AF{{🌬️ Airflow}}
    AF --> G[🥇 Gold e modelo]
    G --> AWS[(☁️ S3 + Athena)]
    S --> MAP[🗺️ Mapa animado]

    subgraph IA [🤖 Parte 2: agentes de IA]
        A1[🏛️ Arquiteto] --> A2[👷 Engenheiro]
        A2 --> A3[🔍 Revisor]
        A3 -. reprova .-> A2
    end
    IA -. gera código para .-> S
```

---

## 📁 Estrutura do repositório

```text
ETA_Project/
├── 📄 README.md                ← você está aqui
├── 🛠️ Data-Engineer-Root/      ✅ pipeline completo (README próprio)
│   ├── docker-compose.yml
│   ├── airflow/dags/
│   ├── producers/  common/  spark/jobs/  scripts/
│   ├── docs/                   🎬 vídeo e capa do mapa
│   └── README.md
└── 🤖 <pasta dos agentes>/     🚧 em desenvolvimento (README próprio)
    ├── agents/                 Arquiteto, Engenheiro, Revisor
    ├── orchestrator/           Gerente que chama os agentes em ordem
    ├── tools/                  Arquivos (com sandbox), memória e Gemini
    ├── memory/                 Convenções do projeto
    └── README.md
```

---

## 🚀 Por onde começar

| Quero... | Vá para |
|---|---|
| 👀 Entender o projeto em 1 minuto | O [vídeo](https://github.com/user-attachments/assets/a294ffa4-6ef6-43a2-9162-baf5f832d229) e os [resultados](#-principais-resultados) |
| 🛠️ Rodar o pipeline no meu computador | [Manual de uso do Data-Engineer-Root](Data-Engineer-Root/README.md) |
| 🧠 Ver as decisões técnicas | [Data-Engineer-Root/README.md → Decisões técnicas](Data-Engineer-Root/README.md) |
| 🤖 Ver a parte com agentes de IA | README da pasta dos agentes |

### ✅ Pré-requisitos gerais

- 💻 Windows 10/11 com **WSL2** e Ubuntu, ou Linux
- 🐳 **Docker Desktop**
- 🔑 Token da API **Olho Vivo** (gratuito, no portal de desenvolvedores da SPTrans)
- ☁️ Conta na **AWS** *(opcional, só para a etapa de nuvem)*
- 🤖 Chave da API do **Gemini** *(só para a Parte 2)*

> 🔒 Nenhuma chave fica no repositório. Cada parte usa um `.env` local, que está no `.gitignore`.

---

## 🗺️ Status do projeto

| Etapa | Status |
|---|---|
| 📨 Coleta em tempo real (Kafka + produtores) | ✅ |
| ⚡ ETL em camadas (Spark) | ✅ |
| 🥇 Gold em lote + modelo de ETA | ✅ |
| 🌬️ Orquestração com Airflow | ✅ |
| ☁️ Data lake na AWS (S3 + Athena) | ✅ envio manual pelo CloudShell |
| 🗺️ Mapa animado | ✅ |
| 🤖 Desenvolvimento com agentes de IA | 🚧 em andamento |
| 📝 Relatório da tarde escrito por IA | ⏳ planejado |
| ⏰ DAG agendada e envio automático para a AWS | ⏳ planejado |

---

## 👤 Autor

**Felipe Banciella**
📊 Dados e automação · 🎓 Análise e Desenvolvimento de Sistemas · ☁️ Azure Databricks Data Engineer Associate

📡 *Dados: API Olho Vivo (SPTrans) e Open-Meteo.*
