resource "azurerm_monitor_action_group" "oncall" {
  name                = "ag-${local.name}-oncall"
  resource_group_name = azurerm_resource_group.this.name
  short_name          = "transit"

  email_receiver {
    name                    = "platform-oncall"
    email_address           = var.alert_email
    use_common_alert_schema = true
  }

  tags = local.tags
}

# Any message landing in a DLQ is a production incident for the owning team.
resource "azurerm_monitor_metric_alert" "dlq_incoming" {
  name                = "alert-${local.name}-dlq-incoming"
  resource_group_name = azurerm_resource_group.this.name
  scopes              = [module.eventhubs.namespace_id]
  description         = "Messages were dead-lettered. Inspect with the dlq-replay workflow (DRY_RUN) and docs/runbook-dlq.md."
  severity            = 2
  frequency           = "PT1M"
  window_size         = "PT5M"

  criteria {
    metric_namespace = "Microsoft.EventHub/namespaces"
    metric_name      = "IncomingMessages"
    aggregation      = "Total"
    operator         = "GreaterThan"
    threshold        = 0

    dimension {
      name     = "EntityName"
      operator = "Include"
      values   = [for svc in local.consuming_services : "${svc}.dlq"]
    }
  }

  action {
    action_group_id = azurerm_monitor_action_group.oncall.id
  }
}

# Throttling = TU/PU capacity exhausted (or partitions too hot). Scale capacity / review keys.
resource "azurerm_monitor_metric_alert" "throttled" {
  name                = "alert-${local.name}-eventhubs-throttled"
  resource_group_name = azurerm_resource_group.this.name
  scopes              = [module.eventhubs.namespace_id]
  severity            = 2
  frequency           = "PT1M"
  window_size         = "PT5M"

  criteria {
    metric_namespace = "Microsoft.EventHub/namespaces"
    metric_name      = "ThrottledRequests"
    aggregation      = "Total"
    operator         = "GreaterThan"
    threshold        = 0
  }

  action {
    action_group_id = azurerm_monitor_action_group.oncall.id
  }
}

resource "azurerm_monitor_metric_alert" "server_errors" {
  name                = "alert-${local.name}-eventhubs-server-errors"
  resource_group_name = azurerm_resource_group.this.name
  scopes              = [module.eventhubs.namespace_id]
  severity            = 1
  frequency           = "PT1M"
  window_size         = "PT5M"

  criteria {
    metric_namespace = "Microsoft.EventHub/namespaces"
    metric_name      = "ServerErrors"
    aggregation      = "Total"
    operator         = "GreaterThan"
    threshold        = 5
  }

  action {
    action_group_id = azurerm_monitor_action_group.oncall.id
  }
}

# Retry storm detector on the services' own logs (ContainerLogV2, written by Container Insights).
resource "azurerm_monitor_scheduled_query_rules_alert_v2" "retry_storm" {
  name                  = "alert-${local.name}-retry-storm"
  resource_group_name   = azurerm_resource_group.this.name
  location              = var.location
  scopes                = [azurerm_log_analytics_workspace.this.id]
  severity              = 2
  evaluation_frequency  = "PT5M"
  window_duration       = "PT15M"
  description           = "More than 100 events routed to a retry topic in 15 min: downstream dependency likely degraded."
  skip_query_validation = true # ContainerLogV2 appears only after Container Insights sends the first logs
  depends_on            = [time_sleep.log_analytics_ready]

  criteria {
    query                   = <<-KQL
      ContainerLogV2
      | where PodNamespace == "${local.k8s_ns}"
      | extend log = parse_json(tostring(LogMessage))
      | where tostring(log.msg) startswith "routed to " and tostring(log.msg) has ".retry"
      | summarize retries = count() by service = tostring(log.service)
    KQL
    time_aggregation_method = "Total"
    metric_measure_column   = "retries"
    operator                = "GreaterThan"
    threshold               = 100
    dimension {
      name     = "service"
      operator = "Include"
      values   = ["*"]
    }
    failing_periods {
      minimum_failing_periods_to_trigger_alert = 1
      number_of_evaluation_periods             = 1
    }
  }

  action {
    action_groups = [azurerm_monitor_action_group.oncall.id]
  }
}

# Optional Azure Managed Grafana (dashboards in docs/grafana/event-hubs-dashboard.json).
resource "azurerm_dashboard_grafana" "this" {
  count                 = var.managed_grafana_enabled ? 1 : 0
  name                  = "graf-${var.project}-${var.environment}"
  resource_group_name   = azurerm_resource_group.this.name
  location              = var.location
  grafana_major_version = 11

  identity {
    type = "SystemAssigned"
  }

  tags = local.tags
}

resource "azurerm_role_assignment" "grafana_reader" {
  count                = var.managed_grafana_enabled ? 1 : 0
  scope                = azurerm_resource_group.this.id
  role_definition_name = "Monitoring Reader"
  principal_id         = azurerm_dashboard_grafana.this[0].identity[0].principal_id
}
