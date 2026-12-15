#!/usr/bin/env bash
# Deploys the dev ("lab") platform from your Mac and wires GitOps:
#   terraform apply -> GitOps values -> image build in ACR (amd64) -> ArgoCD on AKS -> GitHub vars
# Prereqs: az login, scripts/bootstrap-azure.sh already run,
#          brew install terraform kubectl kubelogin helm kustomize jq
set -euo pipefail
say() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
REPO="${GITHUB_REPO:-ramon199298-png/transit-events-platform}"
TF="terraform -chdir=infra/terraform/stack"

for bin in az terraform kubectl kubelogin helm kustomize jq docker; do
  command -v "$bin" >/dev/null || { echo "missing '$bin' -> brew install $bin"; exit 1; }
done
export ARM_SUBSCRIPTION_ID=$(az account show --query id -o tsv)

say "Terraform apply (dev / lab profile) - ~10-15 min, AKS is the slow part"
$TF init -input=false -reconfigure -backend-config=../envs/dev.backend.hcl
# Retry: a few Azure APIs are eventually consistent right after creation (e.g. log alerts on a
# brand-new Log Analytics workspace). Terraform resumes from state, so a re-apply is safe.
# Every attempt still shows the plan and asks for "yes" (Ctrl+C to abort).
for attempt in 1 2 3; do
  $TF apply -input=false -var-file=../envs/dev.tfvars && break
  [ "$attempt" = 3 ] && { echo "terraform apply failed 3 times"; exit 1; }
  say "terraform apply failed (attempt $attempt/3) - retrying in 60s (Ctrl+C to stop)"
  sleep 60
done

out() { $TF output -raw "$1"; }
RG=$(out resource_group); AKS=$(out aks_name); ACR=$(out acr_name)

say "Rendering GitOps values for ArgoCD (k8s/overlays/dev/platform.env)"
scripts/render-gitops-env.sh dev

say "Building linux/amd64 image locally and pushing to ACR (AKS nodes are x86; your Mac is ARM)"
# (ACR Tasks / 'az acr build' is not available on free-credit subscriptions, so we use Docker Desktop)
TAG="dev-$(git rev-parse --short=12 HEAD)"
IMAGE="$(out acr_login_server)/transit-events:$TAG"
az acr login -n "$ACR"
docker buildx build --platform linux/amd64 -t "$IMAGE" --push . || {
  say "buildx failed - falling back to the classic builder"
  DOCKER_BUILDKIT=0 docker build --platform linux/amd64 -t "$IMAGE" . && docker push "$IMAGE"
}
( cd k8s/overlays/dev && kustomize edit set image "transit-events=$IMAGE" )

say "kubectl credentials (Entra ID)"
az aks get-credentials -g "$RG" -n "$AKS" --overwrite-existing
kubelogin convert-kubeconfig -l azurecli

say "App Insights connection string -> Secret 'appinsights' (OpenTelemetry metrics/logs; kept out of git)"
kubectl create namespace transit --dry-run=client -o yaml | kubectl apply -f -
kubectl -n transit create secret generic appinsights \
  --from-literal=connection-string="$($TF output -raw app_insights_connection_string)" \
  --dry-run=client -o yaml | kubectl apply -f -

say "KEDA add-on: pick up its federated identity (reads the lag SAS from Key Vault)"
kubectl -n kube-system rollout restart deploy/keda-operator || true

say "ArgoCD"
helm repo add argo https://argoproj.github.io/argo-helm >/dev/null 2>&1 || true
helm upgrade --install argocd argo/argo-cd -n argocd --create-namespace \
  --set configs.params."server\.insecure"=true --wait --timeout 10m
# Private GitHub repo? ArgoCD needs a read-only token: export ARGOCD_GITHUB_TOKEN=<fine-grained PAT, Contents: read>
if [ -n "${ARGOCD_GITHUB_TOKEN:-}" ]; then
  kubectl -n argocd create secret generic repo-transit-events \
    --from-literal=type=git --from-literal=url="https://github.com/$REPO.git" \
    --from-literal=username=git --from-literal=password="$ARGOCD_GITHUB_TOKEN" \
    --dry-run=client -o yaml \
    | kubectl label --local -f - argocd.argoproj.io/secret-type=repository -o yaml \
    | kubectl apply -f -
fi
kubectl apply -f gitops/argocd/project.yaml -f gitops/argocd/transit-dev.yaml

if command -v gh >/dev/null 2>&1 && gh auth status >/dev/null 2>&1; then
  say "GitHub variables for the release / dlq-replay workflows (environment: dev)"
  gh variable set RESOURCE_GROUP      --env dev --repo "$REPO" --body "$RG"
  gh variable set AKS_NAME            --env dev --repo "$REPO" --body "$AKS"
  gh variable set ACR_NAME            --env dev --repo "$REPO" --body "$ACR"
  gh variable set EVENTHUBS_NAMESPACE --env dev --repo "$REPO" --body "$($TF output -raw eventhubs_namespace_fqdn | cut -d. -f1)"
fi

cat <<MSG

Almost there. ArgoCD deploys what is in GitHub, so publish the GitOps values + image tag:

  git add k8s/overlays/dev infra/terraform/envs && git commit -m "gitops(dev): first deploy" && git push

Then watch it sync:
  kubectl -n argocd port-forward svc/argocd-server 8080:80
  open http://localhost:8080   user: admin
  password: kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' | base64 -d

Business metrics dashboard (Azure Workbook, data after ~5 min of traffic):
  $($TF output -raw operations_workbook_url)

To stop paying (credit), when you finish a session:
  terraform -chdir=infra/terraform/stack destroy -var-file=../envs/dev.tfvars
MSG
