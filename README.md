# Market Pulse — Stock market streaming pipeline

Ingestão de negociações Alpaca IEX via Kafka, processamento Spark Structured Streaming no Azure Kubernetes Service e persistência Delta Lake no ADLS Gen2. Bronze conserva os eventos brutos; Silver valida e deduplica; Gold agrega janelas temporais nativas de 60 segundos com deslocamento de 15 segundos. O BI React consulta Silver e Gold por DuckDB, sem usar os CSVs como fonte.

## Pré-requisitos

Windows PowerShell, Python, Azure CLI, Terraform e kubectl. Para o BI, Node.js 22.12+.

Na raiz do repositório:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r workloads/requirements.txt
az login --use-device-code
$env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
Copy-Item .env.example .env
```

Preencha `ALPACA_API_KEY` e `ALPACA_API_SECRET` em `.env`. Configure o ativo em `config.json`. Não publique credenciais nem arquivos Terraform state.

## Provisionar e executar

```powershell
python main.py create
```

Se o ambiente já existe, preserve o state original e execute `python main.py deploy` para publicar o código revisado, sem recriar o ambiente.

Escolha um modo por execução:

```powershell
python main.py live
python main.py download-history
python main.py historical
```

A sessão configurada no código tem duração de 20 minutos e fronteiras de 15 segundos. Live depende do pregão; download-history consulta o intervalo anterior via REST; historical reproduz uma captura já armazenada ou local. Os intervalos não são uma garantia de latência nem de geração de um CSV novo. Aguarde o encerramento da sessão antes de iniciar outra.

Para processar a Gold a partir de uma Silver existente, use `python main.py maintenance gold`. Consulte [Gold — Structured Streaming](GOLD_STREAMING.md) para o modelo, os checkpoints, exportações e migração. Consulte [BI local](stock-market-bi/README.md) para abrir o painel React. Os diagramas atualizados estão em `docs/`.

## Encerrar a infraestrutura

```powershell
python main.py destroy
```

O comando remove recursos gerenciados e seus dados; preserve os arquivos necessários antes da execução. O state de um ambiente existente deve ser mantido no checkout original.
