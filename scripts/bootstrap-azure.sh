#!/usr/bin/env bash
# One-time setup of Azure + GitHub for this repo (run from the repo root, after `az login`).
#   1. registers the resource providers the stack needs
#   2. app registration + service principal for GitHub Actions, federated with OIDC (no secrets)
#   3. Terraform remote state storage (Bicep: infra/bicep/bootstrap/tfstate.bicep)
#   4. writes the backend config and your user id into infra/terraform/envs/*
#   5. creates GitHub environments + variables (if the GitHub CLI `gh` is installed and logged in)
# Safe to re-run: existing pieces are reused.
set -euo pipefail

REPO="${GITHUB_REPO:-ramon199298-png/transit-events-platform}"
LOCATION="${LOCATION:-mexicocentral}"
APP_NAME="gh-oidc-transit-events-platform"
STATE_RG="rg-transit-tfstate"

say() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }

az account show >/dev/null 2>&1 || { echo "Run 'az login' first."; exit 1; }
SUB_ID=$(az account show --query id -o tsv)
TENANT_ID=$(az account show --query tenantId -o tsv)
ME=$(az ad signed-in-user show --query id -o tsv)
say "Subscription: $(az account show --query name -o tsv) ($SUB_ID)"

say "Registering resource providers (first time takes a few minutes in the background)"
for p in Microsoft.ContainerService Microsoft.EventHub Microsoft.KeyVault Microsoft.ContainerRegistry \
         Microsoft.OperationalInsights Microsoft.OperationsManagement Microsoft.Insights \
         Microsoft.AlertsManagement Microsoft.Web Microsoft.Storage Microsoft.Network \
         Microsoft.ManagedIdentity Microsoft.Dashboard Microsoft.PolicyInsights; do
  az provider register -n "$p" >/dev/null
done

say "App registration for GitHub Actions OIDC: $APP_NAME"
APP_ID=$(az ad app list --display-name "$APP_NAME" --query "[0].appId" -o tsv)
if [ -z "$APP_ID" ]; then
  APP_ID=$(az ad app create --display-name "$APP_NAME" --query appId -o tsv)
fi
az ad sp show --id "$APP_ID" >/dev/null 2>&1 || az ad sp create --id "$APP_ID" >/dev/null
SP_OID=$(az ad sp show --id "$APP_ID" --query id -o tsv)

# GitHub may present the OIDC subject in the classic form (repo:owner/name:...) or in the newer
# immutable-ID form (repo:owner@<ownerId>/name@<repoId>:...). Register both so either works.
PREFIXES="repo:${REPO}"
if command -v gh >/dev/null 2>&1 && gh auth status >/dev/null 2>&1; then
  OWNER_ID=$(gh api "repos/$REPO" --jq .owner.id)
  REPO_ID=$(gh api "repos/$REPO" --jq .id)
  PREFIXES="$PREFIXES repo:${REPO%/*}@${OWNER_ID}/${REPO#*/}@${REPO_ID}"
fi
i=0
for prefix in $PREFIXES; do
  for env in dev production-plan production; do
    if [ "$i" = 0 ]; then name="github-${env}"; else name="github-${env}-ids"; fi
    if ! az ad app federated-credential list --id "$APP_ID" --query "[?name=='$name'] | [0].name" -o tsv | grep -q .; then
      az ad app federated-credential create --id "$APP_ID" --parameters "{
        \"name\": \"$name\",
        \"issuer\": \"https://token.actions.githubusercontent.com\",
        \"subject\": \"${prefix}:environment:${env}\",
        \"audiences\": [\"api://AzureADTokenExchange\"]
      }" >/dev/null
      echo "  federated credential: ${prefix}:environment:${env}"
    fi
  done
  i=$((i+1))
done

# Lab shortcut: Owner on the subscription (Terraform creates role assignments, so Contributor is not
# enough). In a real company: Contributor + a constrained "Role Based Access Control Administrator".
az role assignment create --assignee-object-id "$SP_OID" --assignee-principal-type ServicePrincipal \
  --role Owner --scope "/subscriptions/$SUB_ID" >/dev/null 2>&1 || true

say "Terraform state storage (Bicep)"
az group create -n "$STATE_RG" -l "$LOCATION" -o none
STATE_SA=$(az storage account list -g "$STATE_RG" --query "[0].name" -o tsv)
if [ -z "$STATE_SA" ]; then
  STATE_SA="sttfstate$(openssl rand -hex 4)"
  az deployment group create -g "$STATE_RG" -n tfstate -f infra/bicep/bootstrap/tfstate.bicep \
    -p storageAccountName="$STATE_SA" pipelinePrincipalId="$SP_OID" -o none
fi
# you also run terraform from your Mac (az login): give yourself data-plane access to the state
az role assignment create --assignee-object-id "$ME" --assignee-principal-type User \
  --role "Storage Blob Data Contributor" \
  --scope "$(az storage account show -n "$STATE_SA" -g "$STATE_RG" --query id -o tsv)" >/dev/null 2>&1 || true
echo "  state account: $STATE_SA"

say "Writing backend config and your user id into infra/terraform/envs/"
perl -pi -e "s/^storage_account_name\s*=.*/storage_account_name = \"$STATE_SA\"/; s/^resource_group_name\s*=.*/resource_group_name  = \"$STATE_RG\"/" \
  infra/terraform/envs/dev.backend.hcl infra/terraform/envs/prod.backend.hcl
perl -pi -e "s/^cluster_admin_object_ids\s*=.*/cluster_admin_object_ids = [\"$ME\"]/" infra/terraform/envs/dev.tfvars
# keep each file's own spacing before '=' so 'terraform fmt -check' (CI) stays green
perl -pi -e "s/^(pipeline_object_id\s*=\s*)\"[^\"]*\"/\${1}\"$SP_OID\"/" infra/terraform/envs/dev.tfvars infra/terraform/envs/prod.tfvars
perl -pi -e "s/^location\s*=\s*\"[^\"]*\"/location    = \"$LOCATION\"/" infra/terraform/envs/dev.tfvars

if command -v gh >/dev/null 2>&1 && gh auth status >/dev/null 2>&1; then
  say "GitHub environments and variables on $REPO"
  for env in dev production-plan production; do
    gh api -X PUT "repos/$REPO/environments/$env" >/dev/null
    gh variable set AZURE_CLIENT_ID       --env "$env" --repo "$REPO" --body "$APP_ID"
    gh variable set AZURE_TENANT_ID       --env "$env" --repo "$REPO" --body "$TENANT_ID"
    gh variable set AZURE_SUBSCRIPTION_ID --env "$env" --repo "$REPO" --body "$SUB_ID"
  done
  # production: manual approval by you (needs a public repo or a paid plan for private repos)
  MYID=$(gh api user --jq .id)
  echo "{\"reviewers\":[{\"type\":\"User\",\"id\":$MYID}]}" \
    | gh api -X PUT "repos/$REPO/environments/production" --input - >/dev/null \
    || echo "  (could not add required reviewers to 'production'; set it in GitHub > Settings > Environments)"
else
  say "GitHub CLI not available: create environments dev, production-plan, production in"
  echo "  https://github.com/$REPO/settings/environments  and add to EACH these variables:"
  echo "  AZURE_CLIENT_ID=$APP_ID"
  echo "  AZURE_TENANT_ID=$TENANT_ID"
  echo "  AZURE_SUBSCRIPTION_ID=$SUB_ID"
fi

say "Done. Next: scripts/deploy-dev.sh"
