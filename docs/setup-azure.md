# Puesta en marcha en Azure (de cero a producción)

## Camino rápido con la cuenta gratuita (perfil "lab", ~US$4-6/día del crédito)
```bash
brew install azure-cli terraform kubectl kubelogin helm kustomize jq gh
gh auth login                      # opcional: crea environments/variables de GitHub por ti
az login
scripts/bootstrap-azure.sh         # OIDC para GitHub, tfstate (Bicep), backend, environments
scripts/deploy-dev.sh              # terraform apply + imagen a ACR + ArgoCD en AKS
git add -A && git commit -m "gitops(dev): first deploy" && git push   # ArgoCD sincroniza
```
Apagar para no gastar crédito: `terraform -chdir=infra/terraform/stack destroy -var-file=../envs/dev.tfvars`.
Si `mexicocentral` no está disponible para tu suscripción: `LOCATION=eastus2 scripts/bootstrap-azure.sh`.

Los pasos siguientes explican lo mismo en detalle (y prod).

## 0. Requisitos
Azure CLI, Terraform ≥ 1.9, kubectl + kubelogin, kustomize, jq y una suscripción con permisos de
`Owner` (o `Contributor` + `User Access Administrator`, porque el stack crea role assignments).

## 1. Identidades del pipeline (OIDC, sin secretos)
Crea una app registration por entorno (`sp-transit-dev`, `sp-transit-prod`) y en cada una agrega
**federated credentials**:

| Subject | Uso |
|---|---|
| `repo:ramon199298-png/transit-events-platform:environment:dev` | jobs con `environment: dev` |
| `repo:ramon199298-png/transit-events-platform:environment:production` | apply/promote a prod |
| `repo:ramon199298-png/transit-events-platform:environment:production-plan` | plan de prod en PRs (dale solo `Reader` + acceso al state) |
| `repo:ramon199298-png/transit-events-platform:pull_request` | opcional |

Roles: `Contributor` + `User Access Administrator` (condicionado) en la suscripción o el RG. La identidad de prod
necesita además `AcrPull` sobre el ACR de dev para `az acr import`.
En Azure DevOps se usa una **service connection con workload identity federation** (`sc-transit-dev/prod`).

## 2. Bootstrap del state de Terraform (Bicep)
```bash
az group create -n rg-transit-tfstate -l mexicocentral
az deployment group create -g rg-transit-tfstate -f infra/bicep/bootstrap/tfstate.bicep \
  -p storageAccountName=<único> pipelinePrincipalId=<objectId del SP>
```
Actualiza `storage_account_name` en `infra/terraform/envs/*.backend.hcl`.

## 3. GitHub
* Environments `dev`, `production-plan`, `production`. En **production**: required reviewers y deployment branch = `main`.
* Variables por environment: `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`, `RESOURCE_GROUP`,
  `AKS_NAME`, `ACR_NAME`, `EVENTHUBS_NAMESPACE` (las últimas, tras el primer apply).
* Repo: `SONAR_ENABLED=true`, `SONAR_HOST_URL` (var) y `SONAR_TOKEN` (secret) para SonarQube/SonarCloud.
* Branch protection en `main`: el bot `github-actions` debe poder hacer push de los commits GitOps
  (o usa un GitHub App token que abra un PR auto-mergeable).

## 4. Infraestructura
Haz push de un cambio en `infra/terraform/**` (o ejecuta `infra` manualmente). Pasa por plan → apply dev →
aprobación → apply prod. Cada apply regenera `k8s/overlays/<env>/platform.env` con los client-id de Workload
Identity, el FQDN del namespace y el URI de Key Vault, y hace el commit.

## 5. ArgoCD (una vez por clúster)
```bash
az aks get-credentials -g rg-transit-dev -n aks-transit-dev && kubelogin convert-kubeconfig -l azurecli
helm repo add argo https://argoproj.github.io/argo-helm
helm upgrade --install argocd argo/argo-cd -n argocd --create-namespace
kubectl apply -f gitops/argocd/project.yaml -f gitops/argocd/transit-dev.yaml
```
KEDA (add-on de AKS) necesita usar su identidad federada: anota el ServiceAccount `kube-system/keda-operator`
con el `keda_identity_client_id` de Terraform y reinicia el operador. Detalles en la guía de Microsoft
*"KEDA add-on with workload identity"*.

## 6. Primer release
Push a `src/**` → `release`: CI + Sonar + Trivy → imagen en ACR dev → commit GitOps dev → ArgoCD → smoke test
dentro del clúster → **aprobación** → `az acr import` del mismo tag a ACR prod → commit GitOps prod → smoke test.
Rollback: `git revert` del commit `deploy(prod)`.

## 7. Function de DLQ
```bash
cd functions/dlq_monitor
func azure functionapp publish $(terraform -chdir=../../infra/terraform/stack output -raw function_app_name)
az keyvault secret set --vault-name <kv> -n teams-webhook-url --value <incoming webhook>   # opcional
```

## Costos (orientativo; verifícalo en la calculadora)
Lo más caro de prod es Event Hubs Premium (se cobra por PU/hora) y los nodos de AKS. Para un portafolio,
despliega solo **dev** (Standard 1 TU, AKS Free, 1-2 nodos D2s) y destrúyelo al terminar:
`terraform destroy -var-file=../envs/dev.tfvars`.
