# Market Pulse — Stock market streaming pipeline

Ingestão contínua de negociações Alpaca IEX via WebSocket e Kafka, processamento simultâneo das camadas Bronze, Silver e Gold com Spark Structured Streaming no Azure Kubernetes Service e persistência Delta Lake no ADLS Gen2. Bronze conserva os eventos brutos; Silver valida e deduplica; Gold atualiza janelas event-time de 60 segundos com deslocamento de 15 segundos. O dashboard verifica Silver e Gold a cada segundo e não usa CSVs como fonte.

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

`live` mantém WebSocket, Kafka e as três consultas Spark ativos continuamente até interromper com Ctrl+C. As consultas processam continuamente com gatilhos de um segundo; janelas Gold podem mudar conforme chegam eventos e são commitadas no Delta. Live depende do pregão. `download-history` e `historical` são ferramentas finitas opcionais, separadas do caminho live: a primeira captura um período via REST e a segunda reproduz uma captura já armazenada ou local.

Para processar a Gold a partir de uma Silver existente, use `python main.py maintenance gold`. Consulte [Gold — Structured Streaming](GOLD_STREAMING.md) para o modelo, os checkpoints, exportações e migração. Consulte [BI local](stock-market-bi/README.md) para abrir o painel React. Os diagramas atualizados estão em `docs/`.

## Encerrar a infraestrutura

```powershell
python main.py destroy
```

O comando remove recursos gerenciados e seus dados; preserve os arquivos necessários antes da execução. O state de um ambiente existente deve ser mantido no checkout original.

## 4. Run a session

To try the complete historical path, run these commands in order in the same PowerShell window. Wait for the first command to finish.

```powershell
python main.py download-history
python main.py historical
```

Capture fixes the UTC end time before the pod starts. The blob covers the half-open interval from 12 minutes before that time up to the end time. A quiet window saves zero trades and replays as four empty intervals. To see populated output outside trading hours, replay an earlier populated capture by filename, for example `python main.py historical --capture 20261202T150000000000Z.jsonl.gz`. Use a filename that exists in your storage account.

### Replay a local capture

Place the original timestamped `.jsonl.gz` file under `historical-data/<SYMBOL>/` (for example, `historical-data/NVDA/`). From the project root, run `python main.py historical`. The launcher picks the latest local capture by the UTC timestamp in its filename, verifies it, and uploads it to `exports/<SYMBOL>/history/windows/` before submitting the replay job. With no local window, the producer uses the latest capture already in Azure. An identical blob is reused, and conflicting contents stop the replay.

To choose a specific file, pass a local path:

```powershell
python main.py historical --capture ".\historical-data\NVDA\20261202T150000000000Z.jsonl.gz"
```

Use the actual filename and symbol. To select a window stored only in Azure, pass its filename without a directory.

For incoming trades, run this command during an active IEX session.

