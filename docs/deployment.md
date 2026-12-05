# Deploy the stock streaming pipeline

The platform has two lifecycles. A local operator reviews Terraform plans and manages Azure resources. A GitHub Actions push can update the Kafka manifest and publish a new workload bundle on an already-running platform. Neither deployment nor platform creation launches a trading run.

## 1. Prepare the operator and Azure subscription

Install Python 3.11/3.12, Azure CLI, Terraform 1.9–1.x, kubectl and PowerShell. Use the two login commands in the [quick start](../README.md) and install the root requirements. The local identity needs rights to read subscription policy, regional quotas and SKU availability, create and remove project resources, list the project storage keys and retrieve AKS credentials. Register Microsoft.Compute, Microsoft.Network, Microsoft.ContainerService, Microsoft.ManagedIdentity and Microsoft.Storage if the subscription has not already registered them. The AKS node needs outbound access to the image registries, PyPI, Maven, Alpaca and Azure Storage.

Terraform keeps its state in `infra/terraform.tfstate`. Preserve that file and your project settings when moving machines. Never commit Terraform state, credentials or downloaded market history. The launcher checks for existing groups before creating a fresh state. For a clean rebuild, first back up history, destroy from the authoritative clone, then create from that clone.

## 2. Provision the platform once

~~~powershell
python main.py plan
python main.py create
python main.py ready
~~~

Inspect the Terraform plan before approving. The initial region scan starts with East US, West US and Chile Central, then checks other advertised AKS regions for policy, AKS availability, VM availability and quota. The supplied node is one Standard_D4s_v4. The Terraform configuration uses the Free AKS control-plane tier, a managed OS disk and Standard LRS storage. The node, disks, networking, storage operations and any traffic may incur charges. A region passing the checks can still run out of capacity.

Terraform creates the resource group, AKS and its managed node group, and an HNS-enabled account with private `data`, `checkpoints` and `exports` containers. Bootstrap installs the namespace, storage Secret, Kafka StatefulSet and topic, then publishes the first workload revision. `ready` prints true when Azure reports a running, provisioned cluster, a provisioned tagged storage account, and Kubernetes reports the namespace, a ready Kafka replica, storage Secret and release pointer. Authentication and permission failures exit with an error.

To publish updated workloads, run `python main.py deploy` from the new checkout once readiness is true.

### Moving captures from an earlier installation

The renamed infrastructure requires a separate checkout and state. Keep the original account until the files you want are backed up. For a timestamp-named 12-minute capture, download the original gzip blob into `historical-data/<SYMBOL>/` in the new checkout, and set the new project's symbol to the stock inside it. Keep the filename intact because it identifies the UTC window. After deployment, run `python main.py historical --capture ".\historical-data\<SYMBOL>\<filename>.jsonl.gz"`. The launcher validates the file, uploads it to the new account under `exports/<SYMBOL>/history/windows/`, and replays it through Kafka. Retain older tables and checkpoints in the original account or back them up separately. Replay builds the new symbol's Delta tables.

## 3. Enable GitHub push deployment

Commit the contents of this project at your repository root, including `.github/workflows/deploy.yml`. The included workflow monitors `main` and supports a manual dispatch. Change the branch filter if your default branch differs. Create a GitHub environment named `market-streaming`.

Use a Microsoft Entra application and service principal authorized for this repository. The following one-time PowerShell setup creates a new identity. Replace the repository value. Run these commands as an identity authorized to create Entra apps and role assignments. If you reuse an existing application, use its client ID and its service principal object ID instead of creating another.

~~~powershell
$repo = "YOUR-GITHUB-OWNER/YOUR-REPOSITORY"
$client = az ad app create --display-name market-streaming-deployer --query appId -o tsv
$principal = az ad sp create --id $client --query id -o tsv
$tenant = az account show --query tenantId -o tsv
$credential = @{
    name = "github-market-streaming"
    issuer = "https://token.actions.githubusercontent.com"
    subject = "repo:${repo}:environment:market-streaming"
    audiences = @("api://AzureADTokenExchange")
}
$credential | ConvertTo-Json | Set-Content -Encoding ascii github-oidc.tmp.json
az ad app federated-credential create --id $client --parameters "@github-oidc.tmp.json"
Remove-Item github-oidc.tmp.json
az role assignment create --assignee-object-id $principal --assignee-principal-type ServicePrincipal --role Reader --scope "/subscriptions/$env:ARM_SUBSCRIPTION_ID"
@{deploy_principal_id=$principal} | ConvertTo-Json | Set-Content -Encoding ascii infra/deploy.auto.tfvars.json
python main.py create
~~~

Reader at subscription scope allows readiness discovery after the project group has been deleted. Terraform assigns **Azure Kubernetes Service Cluster User Role** at the individual AKS resource when `deploy_principal_id` is configured and restores that assignment on rebuild. Keep the optional local tfvars file for subsequent runs. The Terraform operator needs role-assignment write/delete rights for this option. In the supplied AKS configuration local accounts are enabled and Entra Kubernetes authorization is not configured. Treat access to its cluster credentials as privileged. Restrict the deployment environment to the intended branch and trusted maintainers. For an Entra-integrated cluster, configure Kubernetes authorization separately for namespace and workload access.

In GitHub → Settings → Environments → market-streaming, set these **environment variables**.

| Name | Value |
| --- | --- |
| AZURE_CLIENT_ID | Application client ID, `$client` |
| AZURE_TENANT_ID | Directory ID, `$tenant` |
| AZURE_SUBSCRIPTION_ID | Project subscription ID, `$env:ARM_SUBSCRIPTION_ID` |

Push a change under `workloads/`, to the launcher, to the deployment module or to the workflow. Actions authenticates using OIDC and checks readiness before installing Spark test dependencies. An absent or stopped platform yields a successful skip. Azure or Kubernetes access errors fail visibly. When ready, the workflow runs the tests, applies the Kafka manifest and waits for its rollout, then uploads a content-addressed ConfigMap containing the Python modules, driver entry point, dependency list and Job templates. It switches the release pointer only after the bundle exists.

The “VM” in this project is an AKS-managed node. Each Job mounts the selected workload files at `/app` inside a pod on that node. New runs use the updated files without SSH or a node-disk copy. Active runs keep their pinned revision. The next `create` bootstraps from the operator’s checkout when a push happened during teardown. Pull the current branch on the local scheduling machine before rebuilding or using changed operator commands. Changes to Terraform require a separate reviewed `plan` and `create`. Changes to stateful streaming keys or schemas may require a fresh pair of data and checkpoint paths and replay from backup.

## 4. Verify a deployment

~~~powershell
az aks get-credentials -g rg-market-streaming -n aks-market-streaming --overwrite-existing
kubectl -n market-streaming get statefulset kafka
$symbol = (Get-Content -Raw config.json | ConvertFrom-Json).symbol.ToLowerInvariant()
kubectl -n market-streaming get cm "market-release-$symbol" -o jsonpath='{.data.bundle}'
python main.py ready
~~~

Run a capture and replay using the [quick start](../README.md). Check the four interval files under the printed run ID and the completed job status.
    
For local tests run `python -m unittest discover -s tests`. The Spark test needs Java 17 and `pip install pyspark==3.5.3`; its fixture uses a local stream, checkpoint restart, duplicate trade and out-of-order nanosecond timestamps. The archive test exercises the transfer functions with an in-memory blob substitute.

## 5. Destroy and check Network Watcher

Pause scheduled writers and let the active session finish. Download history and result files you need. Run `python main.py destroy` from the state-owning checkout. Terraform shows the destruction plan. Destroy removes the account as well as the cluster, including its Kafka disk. Downloaded files in `historical-data/` survive.

The launcher removes an empty NetworkWatcherRG, or its sole project-region watcher and group, without a separate prompt. It retains shared groups when other resources, regional virtual networks, flow logs or connection monitors remain. Terraform still prompts for the overall infrastructure destruction plan.

If a previous teardown already removed the project group, supply the original region to retry watcher cleanup. For example:

~~~powershell
python main.py destroy --watcher-region eastus
az group exists -n rg-market-streaming
az group exists -n rg-market-streaming-nodes
az group exists -n NetworkWatcherRG
~~~

The cleanup operator needs subscription-wide read visibility for networks and permission to remove the watcher and group. A shared watcher can be retained deliberately. The workflow identity and any subscription-level Reader grant are reusable across rebuilds and are managed separately from the project.

[Azure Network Watcher lifecycle](https://learn.microsoft.com/en-us/azure/network-watcher/network-watcher-create) · [Azure login with GitHub OIDC](https://learn.microsoft.com/en-us/azure/developer/github/connect-from-azure-openid-connect)
