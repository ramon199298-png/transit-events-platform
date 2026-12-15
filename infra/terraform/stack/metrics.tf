# ---------------------------------------------------------------------------------------------
# Business metrics pipeline (no new paid services: reuses App Insights + Log Analytics)
#
#   Event Hubs topics -> metrics-aggregator (own Kafka consumer group, AKS)
#     -> OpenTelemetry -> App Insights customMetrics -> Workbook "Transit operations" + alerts below
#   Pod stdout (JSON logs) -> Container Insights -> Log Analytics ContainerLogV2 -> same Workbook
# ---------------------------------------------------------------------------------------------
locals {
  appi_type = "microsoft.insights/components"
  law_type  = "microsoft.operationalinsights/workspaces"

  kql_delay_by_route = <<-KQL
    customMetrics
    | where name == "transit.trip.delay_seconds"
    | extend route = tostring(customDimensions.route_id)
    | summarize avg_delay_min = round(sum(valueSum) / sum(valueCount) / 60.0, 1) by bin(timestamp, 1m), route
    | render timechart
  KQL

  kql_on_time = <<-KQL
    customMetrics
    | where name == "transit.trip.stop_arrivals"
    | extend route = tostring(customDimensions.route_id), is_on_time = tostring(customDimensions.on_time)
    | summarize arrivals = sum(valueSum), on_time_arrivals = sumif(valueSum, is_on_time == "true") by route
    | extend on_time_pct = round(100.0 * on_time_arrivals / arrivals, 1)
    | project route, arrivals, on_time_pct
    | order by route asc
  KQL

  kql_tickets = <<-KQL
    customMetrics
    | where name == "transit.tickets"
    | summarize tickets = sum(valueSum) by bin(timestamp, 1m), status = tostring(customDimensions.status)
    | render columnchart
  KQL

  kql_revenue = <<-KQL
    customMetrics
    | where name == "transit.revenue_mxn"
    | summarize revenue_mxn = round(sum(valueSum), 2) by bin(timestamp, 5m)
    | render timechart
  KQL

  kql_bus_silence = <<-KQL
    customMetrics
    | where name == "transit.bus.silence_seconds" and timestamp > ago(10m)
    | summarize arg_max(timestamp, value) by bus = tostring(customDimensions.bus_id), route = tostring(customDimensions.route_id)
    | project bus, route, silent_s = round(value, 0), last_report = timestamp
    | order by silent_s desc
  KQL

  kql_errors = <<-KQL
    ContainerLogV2
    | where PodNamespace == "${local.k8s_ns}"
    | extend log = parse_json(tostring(LogMessage))
    | where tostring(log.level) in ("WARNING", "ERROR")
    | summarize count() by bin(TimeGenerated, 5m), service = tostring(log.service), level = tostring(log.level)
    | render timechart
  KQL

  kql_parked = <<-KQL
    ContainerLogV2
    | where PodNamespace == "${local.k8s_ns}"
    | extend log = parse_json(tostring(LogMessage))
    | where tostring(log.msg) startswith "routed to "
    | extend destination = extract(@"routed to (\S+)", 1, tostring(log.msg))
    | summarize events = count() by bin(TimeGenerated, 5m), destination
    | render columnchart
  KQL

  workbook_header = {
    type    = 1
    name    = "title"
    content = { json = "## Transit operations\nLive business metrics computed from the Kafka topics by **metrics-aggregator**, plus platform health from the pods' logs." }
  }

  workbook_queries = [
    { title = "Average delay per route (min)", query = local.kql_delay_by_route, res = local.appi_type, viz = "timechart", width = "50" },
    { title = "On-time % per route (delay <= 2 min)", query = local.kql_on_time, res = local.appi_type, viz = "table", width = "50" },
    { title = "Tickets per minute by status", query = local.kql_tickets, res = local.appi_type, viz = "barchart", width = "50" },
    { title = "Revenue (MXN, purchased - refunded)", query = local.kql_revenue, res = local.appi_type, viz = "timechart", width = "50" },
    { title = "Buses: seconds since last GPS report", query = local.kql_bus_silence, res = local.appi_type, viz = "table", width = "50" },
    { title = "Events parked in retry / DLQ", query = local.kql_parked, res = local.law_type, viz = "barchart", width = "50" },
    { title = "Warnings and errors per service (application logs)", query = local.kql_errors, res = local.law_type, viz = "timechart", width = "100" },
  ]
}

resource "random_uuid" "workbook" {}

resource "azurerm_application_insights_workbook" "operations" {
  name                = random_uuid.workbook.result
  resource_group_name = azurerm_resource_group.this.name
  location            = var.location
  display_name        = "Transit operations (${var.environment})"
  source_id           = lower(azurerm_application_insights.this.id)
  category            = "workbook"
  tags                = local.tags

  data_json = jsonencode({
    version = "Notebook/1.0"
    items = concat([local.workbook_header], [
      for i, it in local.workbook_queries : {
        type        = 3
        name        = "q${i}"
        customWidth = it.width
        content = {
          version                 = "KqlItem/1.0"
          title                   = it.title
          query                   = it.query
          size                    = 0
          timeContext             = { durationMs = 3600000 }
          queryType               = 0
          resourceType            = it.res
          crossComponentResources = [it.res == local.appi_type ? azurerm_application_insights.this.id : azurerm_log_analytics_workspace.this.id]
          visualization           = it.viz
        }
      }
    ])
    fallbackResourceIds = [azurerm_application_insights.this.id]
  })
}

# Route delay > 15 min on average over the last 10 min (dimension = route).
resource "azurerm_monitor_scheduled_query_rules_alert_v2" "route_delay" {
  name                  = "alert-${local.name}-route-delay"
  resource_group_name   = azurerm_resource_group.this.name
  location              = var.location
  scopes                = [azurerm_application_insights.this.id]
  severity              = 2
  evaluation_frequency  = "PT5M"
  window_duration       = "PT10M"
  description           = "Average arrival delay of a route above 15 minutes (metrics-aggregator). Check traffic / incidents on that route."
  skip_query_validation = true # customMetrics rows appear only after the first export
  depends_on            = [time_sleep.log_analytics_ready]

  criteria {
    query                   = <<-KQL
      customMetrics
      | where name == "transit.trip.delay_seconds"
      | summarize avg_delay_s = sum(valueSum) / sum(valueCount) by route = tostring(customDimensions.route_id)
    KQL
    time_aggregation_method = "Maximum"
    metric_measure_column   = "avg_delay_s"
    operator                = "GreaterThan"
    threshold               = 900
    dimension {
      name     = "route"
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

# A bus that was running stopped sending GPS for more than 5 minutes (device, network or breakdown).
resource "azurerm_monitor_scheduled_query_rules_alert_v2" "bus_silent" {
  name                  = "alert-${local.name}-bus-silent"
  resource_group_name   = azurerm_resource_group.this.name
  location              = var.location
  scopes                = [azurerm_application_insights.this.id]
  severity              = 2
  evaluation_frequency  = "PT5M"
  window_duration       = "PT5M"
  description           = "A bus has not reported GPS for more than 5 minutes (transit.bus.silence_seconds)."
  skip_query_validation = true
  depends_on            = [time_sleep.log_analytics_ready]

  criteria {
    query                   = <<-KQL
      customMetrics
      | where name == "transit.bus.silence_seconds"
      | summarize silent_s = max(value) by bus = tostring(customDimensions.bus_id)
    KQL
    time_aggregation_method = "Maximum"
    metric_measure_column   = "silent_s"
    operator                = "GreaterThan"
    threshold               = 300
    dimension {
      name     = "bus"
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
