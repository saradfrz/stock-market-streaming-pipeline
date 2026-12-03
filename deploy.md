# Deploy the NVDA pipeline

The platform has two lifecycles. A local operator reviews Terraform plans and manages Azure resources. A GitHub Actions push can update the Kafka manifest and publish a new workload bundle on an already-running platform. Neither deployment nor platform creation launches a trading run.

## 1. Prepare the operator and Azure subscription

Install Python 3.11/3.12, Azure CLI, Terraform 1.9–1.x, kubectl and PowerShell. Use the two login commands in README.md and install the root requirements. The local identity needs rights to read subscription policy, regional quotas and SKU availability, create and remove lab resources, list the lab storage keys and retrieve AKS credentials. Register Microsoft.Compute, Microsoft.Network, Microsoft.ContainerService, Microsoft.ManagedIdentity and Microsoft.Storage if the subscription has not already registered them. The AKS node needs outbound access to the image registries, PyPI, Maven, Alpaca and Azure Storage.

Terraform keeps its state in `infra/terraform.tfstate`. Preserve that file and your lab settings when moving machines. Never commit Terraform state, credentials or downloaded market history. The launcher checks for existing groups before creating a fresh state. For a clean rebuild, first back up history, destroy from the authoritative clone, then create from that clone.

## 2. Provision the platform once

~~~powershell
python main.py plan
python main.py create
python main.py ready
~~~

Inspect the Terraform plan before approving. The initial region scan checks East US, West US and Chile Central for policy, AKS availability, VM availability and quota. The supplied node is one Standard_D4s_v4. The Terraform configuration uses the Free AKS control-plane tier, a managed OS disk and Standard LRS storage. The node, disks, networking, storage operations and any traffic may incur charges. A region passing the checks can still run out of capacity.

Terraform creates the resource group, AKS and its managed node group, and an HNS-enabled account with private `data`, `checkpoints` and `exports` containers. Bootstrap installs the namespace, storage Secret, Kafka StatefulSet and topic, then publishes the first workload revision. `ready` prints true when Azure reports a running, provisioned cluster, a provisioned tagged storage account, and Kubernetes reports the namespace, a ready Kafka replica, storage Secret and release pointer. Authentication and permission failures exit with an error.

For a history-only session use `python main.py create-storage`. This targeted Terraform apply creates the container resources and their dependencies. Storage-only selection checks storage availability and location policy. It does not require AKS quota. A later full `create` reuses the recorded region and requires AKS quota there. If compute is unavailable there, download the capture, destroy the storage-only lab and use full `create` for a fresh region selection. It does not stop an existing AKS cluster. For an existing machine or a manual code update, run `python main.py deploy` after readiness is true.

**Upgrading a running older lab.** Use the original state. Stop the old continuously running writers with `kubectl -n nvda-streaming scale deployment/collector deployment/medallion --replicas=0` using the lab context. Then run `create` to bootstrap this revision. The streams use the unversioned paths listed in the README. If your existing tables are in a versioned directory, those tables and checkpoints are separate from this run. Kafka retention determines how much of the original topic is still replayable. Historical archives are generated from Alpaca by the new capture command.

## 3. Enable GitHub push deployment

Commit the contents of this project at your repository root, including `.github/workflows/deploy.yml`. The included workflow monitors `main` and supports a manual dispatch. Change the branch filter if your default branch differs. Create a GitHub environment named `nvda-lab`.

Use a Microsoft Entra application and service principal authorized for this repository. The following one-time PowerShell setup creates a new identity. Replace the repository value. Run these commands as an identity authorized to create Entra apps and role assignments. If you reuse an existing application, use its client ID and its service principal object ID instead of creating another.

~~~powershell
$repo = "YOUR-GITHUB-OWNER/YOUR-REPOSITORY"
$client = az ad app create --display-name nvda-lab-deployer --query appId -o tsv
$principal = az ad sp create --id $client --query id -o tsv
$tenant = az account show --query tenantId -o tsv
$credential = @{
    name = "github-nvda-lab"
    issuer = "https://token.actions.githubusercontent.com"
    subject = "repo:${repo}:environment:nvda-lab"
    audiences = @("api://AzureADTokenExchange")
}
$credential | ConvertTo-Json | Set-Content -Encoding ascii github-oidc.tmp.json
az ad app federated-credential create --id $client --parameters "@github-oidc.tmp.json"
Remove-Item github-oidc.tmp.json
az role assignment create --assignee-object-id $principal --assignee-principal-type ServicePrincipal --role Reader --scope "/subscriptions/$env:ARM_SUBSCRIPTION_ID"
@{deploy_principal_id=$principal} | ConvertTo-Json | Set-Content -Encoding ascii infra/deploy.auto.tfvars.json
python main.py create
~~~

Reader at subscription scope allows readiness discovery after the lab group has been deleted. Terraform assigns **Azure Kubernetes Service Cluster User Role** at the individual AKS resource when `deploy_principal_id` is configured and restores that assignment on rebuild. Keep the optional local tfvars file for subsequent runs. The Terraform operator needs role-assignment write/delete rights for this option. In the supplied AKS configuration local accounts are enabled and Entra Kubernetes authorization is not configured. Treat access to its cluster credentials as privileged. Restrict the deployment environment to the intended branch and trusted maintainers. For an Entra-integrated cluster, configure Kubernetes authorization separately for namespace and workload access.

In GitHub → Settings → Environments → nvda-lab, set these **environment variables**.

| Name | Value |
| --- | --- |
| AZURE_CLIENT_ID | Application client ID, `$client` |
| AZURE_TENANT_ID | Directory ID, `$tenant` |
| AZURE_SUBSCRIPTION_ID | Lab subscription ID, `$env:ARM_SUBSCRIPTION_ID` |

Push a change under `workloads/`, to the launcher, to the deployment module or to the workflow. Actions authenticates using OIDC and checks readiness before installing Spark test dependencies. An absent or stopped platform yields a successful skip. Azure or Kubernetes access errors fail visibly. When ready, the workflow runs the tests, applies the Kafka manifest and waits for its rollout, then uploads a content-addressed ConfigMap containing the Python modules, driver entry point, dependency list and Job templates. It switches the release pointer only after the bundle exists.

The “VM” in this project is an AKS-managed node. Each Job mounts the selected workload files at `/app` inside a pod on that node. New runs use the updated files without SSH or a node-disk copy. Active runs keep their pinned revision. The next `create` bootstraps from the operator’s checkout when a push happened during teardown. Pull the current branch on the local scheduling machine before rebuilding or using changed operator commands. Changes to Terraform require a separate reviewed `plan` and `create`. Changes to stateful streaming keys or schemas may require a fresh pair of data and checkpoint paths and replay from backup.

## 4. Verify a deployment

~~~powershell
az aks get-credentials -g rg-nvda-streaming-lab -n aks-nvda-lab --overwrite-existing
kubectl -n nvda-streaming get statefulset kafka
kubectl -n nvda-streaming get cm nvda-release -o jsonpath='{.data.bundle}'
python main.py ready
~~~

Compare the bundle ID to the one in the Actions log. Use README.md’s capture → download → destroy → create → upload → replay sequence for acceptance. After Gold succeeds, inspect Storage browser → exports →  silver-version directory. Check ordinary Parquet and CSV and the daily one-minute file in the nvda prefix. In another terminal, `kubectl -n nvda-streaming get jobs -w` shows the individual stages. Spark and producer Job logs are printed at completion.

For local tests run `python -m unittest discover -s tests`. The Spark test needs Java 17 and `pip install pyspark==3.5.3`; its fixture uses a local stream, checkpoint restart, duplicate trade and out-of-order nanosecond timestamps. The archive test exercises the transfer functions with an in-memory blob substitute.

## 5. Destroy and check Network Watcher

Stop cron or the live follow loop and let the active Job finish. Download history and result files you need. Run `python main.py destroy` from the state-owning checkout. Terraform shows the destruction plan. Destroy removes the account as well as the cluster, including its Kafka disk. Downloaded files in `historical-data/` survive.

Azure can create a subscription-level group named `NetworkWatcherRG` when virtual networking is enabled. Before the first create, the launcher records whether that group or a previous lab already existed. After Terraform succeeds, cleanup checks the group. A new, empty lab-associated group can be removed. If it contains only the lab-region watcher, cleanup checks for remaining regional virtual networks, flow logs and connection monitors, and asks you to type the group name before removing that watcher. It rechecks that the group is empty before deleting it. Shared resources, other regions or a declined confirmation leave the group intact.

For the existing group from your previous deployment, explicitly include it when destroying. If Terraform was already destroyed, provide the actual former lab region as well.

~~~powershell
python main.py destroy --include-existing-watcher
# Example only when Terraform already has an empty state
python main.py destroy --include-existing-watcher --watcher-region eastus
az group exists -n rg-nvda-streaming-lab
az group exists -n rg-nvda-streaming-lab-nodes
az group exists -n NetworkWatcherRG
~~~

The cleanup operator needs subscription-wide read visibility for networks and permission to remove the watcher and group. A shared watcher can be retained deliberately. The workflow identity and any subscription-level Reader grant are reusable across rebuilds and are managed separately from the lab.

[Azure Network Watcher lifecycle](https://learn.microsoft.com/en-us/azure/network-watcher/network-watcher-create) · [Azure login with GitHub OIDC](https://learn.microsoft.com/en-us/azure/developer/github/connect-from-azure-openid-connect)
