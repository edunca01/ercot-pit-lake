# The observability module on its own: both channels optional, grants follow extra_objects.

mock_provider "aws" {
  source = "./tests"
}

variables {
  account_id           = "123456789012"
  image_uri            = "repo@sha256:0"
  ingest_function_name = "ercot-ingest"
  ingest_log_group     = "/aws/lambda/ercot-ingest"
  ingest_log_group_arn = "arn:aws:logs:us-east-1:123456789012:log-group:/aws/lambda/ercot-ingest"
  lake_bucket          = "test-lake"
  lake_bucket_arn      = "arn:aws:s3:::test-lake"
}

run "no_channels" {
  command = apply

  module {
    source = "../modules/observability"
  }

  assert {
    condition     = length(aws_sns_topic_subscription.email) == 0 && length(aws_chatbot_slack_channel_configuration.alerts) == 0
    error_message = "no email subscription or Slack binding unless configured"
  }

  assert {
    condition = (
      aws_lambda_function.daily_report.environment[0].variables.ALERTS_TOPIC_ARN == ""
      && aws_lambda_function.daily_report.environment[0].variables.ACTIONS_TOPIC_ARN == ""
    )
    error_message = "the report sends nowhere when no channel is configured"
  }

  assert {
    condition     = length([for s in data.aws_iam_policy_document.freshness.statement : s if s.sid == "ReadExtraObjects"]) == 0
    error_message = "no extra read grant without extra objects"
  }

  assert {
    condition = (
      aws_lambda_function_event_invoke_config.freshness.maximum_retry_attempts == 0
      && aws_lambda_function_event_invoke_config.daily_report.maximum_retry_attempts == 0
      && aws_lambda_function_event_invoke_config.freshness.maximum_event_age_in_seconds < 300
    )
    error_message = "no asynchronous retries, and a queued freshness check dies before the next one"
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.data_stale.treat_missing_data == "breaching"
    error_message = "a freshness Lambda that stops publishing must fire the alarm"
  }

  assert {
    condition     = length(aws_cloudwatch_metric_alarm.watch_stale) == 0 && length(output.alarm_names) == 2
    error_message = "no watches, no watch alarms: the lake's two alarms only"
  }

  assert {
    condition = (
      aws_cloudwatch_metric_alarm.data_stale.alarm_name == "ercot-data-stale"
      && aws_cloudwatch_metric_alarm.data_stale.namespace == "ErcotIngest"
      && aws_cloudwatch_metric_alarm.data_stale.metric_name == "StaleProducts"
      && aws_cloudwatch_metric_alarm.data_stale.statistic == "Maximum"
      && aws_cloudwatch_metric_alarm.data_stale.period == 300
      && aws_cloudwatch_metric_alarm.data_stale.evaluation_periods == 3
      && aws_cloudwatch_metric_alarm.data_stale.datapoints_to_alarm == 3
      && aws_cloudwatch_metric_alarm.data_stale.threshold == 0
      && aws_cloudwatch_metric_alarm.data_stale.comparison_operator == "GreaterThanThreshold"
      && toset(aws_cloudwatch_metric_alarm.data_stale.alarm_actions) == toset([aws_sns_topic.alerts.arn, aws_sns_topic.actions.arn])
      && toset(aws_cloudwatch_metric_alarm.data_stale.ok_actions) == toset([aws_sns_topic.alerts.arn, aws_sns_topic.actions.arn])
      && startswith(aws_cloudwatch_metric_alarm.data_stale.alarm_description, "At least one product or heartbeat is past its stale_after_min")
    )
    error_message = "the data alarm is as it was before watches had alarms"
  }

  assert {
    condition = (
      aws_cloudwatch_metric_alarm.report_failed.alarm_name == "ercot-daily-report-invocation-errors"
      && aws_cloudwatch_metric_alarm.report_failed.namespace == "AWS/Lambda"
      && aws_cloudwatch_metric_alarm.report_failed.metric_name == "Errors"
      && aws_cloudwatch_metric_alarm.report_failed.dimensions == tomap({ FunctionName = "ercot-daily-report" })
      && aws_cloudwatch_metric_alarm.report_failed.statistic == "Sum"
      && aws_cloudwatch_metric_alarm.report_failed.period == 900
      && aws_cloudwatch_metric_alarm.report_failed.evaluation_periods == 1
      && aws_cloudwatch_metric_alarm.report_failed.threshold == 0
      && aws_cloudwatch_metric_alarm.report_failed.treat_missing_data == "notBreaching"
      && toset(aws_cloudwatch_metric_alarm.report_failed.alarm_actions) == toset([aws_sns_topic.alerts.arn, aws_sns_topic.actions.arn])
      && toset(aws_cloudwatch_metric_alarm.report_failed.ok_actions) == toset([aws_sns_topic.alerts.arn, aws_sns_topic.actions.arn])
    )
    error_message = "the report alarm is as it was before watches had alarms"
  }
}

run "one_alarm_per_watch" {
  command = apply

  module {
    source = "../modules/observability"
  }

  variables {
    slack_recoveries = false
    watches = {
      "battery-paper-run" = { limit = 1800, owner = "ercot-bess-dispatch", key = "manifests/paper/latest.json", field = "run_at" }
      "other-run"         = { limit = 40, owner = "another-repo", key = "status.json", field = "checked_at" }
    }
  }

  assert {
    condition     = length(aws_cloudwatch_metric_alarm.watch_stale) == 2
    error_message = "one alarm per watch"
  }

  assert {
    condition = (
      aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].alarm_name == "ercot-watch-battery-paper-run-stale"
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].namespace == "ErcotIngest"
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].metric_name == "FreshnessMinutes"
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].dimensions == tomap({ watch = "battery-paper-run" })
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].statistic == "Maximum"
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].threshold == 1800
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].comparison_operator == "GreaterThanThreshold"
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].period == 300
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].evaluation_periods == 3
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].datapoints_to_alarm == 3
      && aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].treat_missing_data == "breaching"
    )
    error_message = "a watch alarm is on its own FreshnessMinutes series, at its limit, 3 of 3, missing data breaching"
  }

  assert {
    condition = (
      aws_cloudwatch_metric_alarm.watch_stale["battery-paper-run"].alarm_description == "Not a lake failure. Owner: ercot-bess-dispatch. manifests/paper/latest.json field run_at is older than 1800 min, missing or unreadable. If ercot-data-stale fired too, the checker itself stopped."
      && aws_cloudwatch_metric_alarm.watch_stale["other-run"].threshold == 40
      && aws_cloudwatch_metric_alarm.watch_stale["other-run"].dimensions == tomap({ watch = "other-run" })
    )
    error_message = "the description names the owner, the object and the limit"
  }

  assert {
    condition = (
      aws_cloudwatch_metric_alarm.watch_stale["other-run"].alarm_actions == aws_cloudwatch_metric_alarm.data_stale.alarm_actions
      && aws_cloudwatch_metric_alarm.watch_stale["other-run"].ok_actions == aws_cloudwatch_metric_alarm.data_stale.ok_actions
    )
    error_message = "a watch alarm notifies exactly where the data alarm does, recoveries included"
  }

  assert {
    condition = output.alarm_names == [
      "ercot-data-stale",
      "ercot-daily-report-invocation-errors",
      "ercot-watch-battery-paper-run-stale",
      "ercot-watch-other-run-stale",
    ]
    error_message = "the alarm names list the watches after the lake's two, in name order"
  }
}

run "both_channels_and_extra_objects" {
  command = apply

  module {
    source = "../modules/observability"
  }

  variables {
    alert_email = "alerts@example.com"
    slack = {
      configuration_name = "alerts"
      team_id            = "T0"
      channel_id         = "C0"
    }
    extra_objects = [
      { bucket_arn = "arn:aws:s3:::test-lake", key = "status/a.json" },
      { bucket_arn = "arn:aws:s3:::other", key = "status/b.json" },
      { bucket_arn = "arn:aws:s3:::other", key = "reports/c.json" },
    ]
  }

  assert {
    condition     = length(aws_sns_topic_subscription.email) == 1 && length(aws_chatbot_slack_channel_configuration.alerts) == 1
    error_message = "each configured channel is created"
  }

  assert {
    condition = one([
      for s in data.aws_iam_policy_document.freshness.statement : s.resources
      if s.sid == "ReadExtraObjects"
      ]) == toset([
      "arn:aws:s3:::test-lake/status/a.json",
      "arn:aws:s3:::other/status/b.json",
      "arn:aws:s3:::other/reports/c.json",
    ])
    error_message = "exactly the declared objects are readable"
  }

  assert {
    condition = length([
      for s in data.aws_iam_policy_document.freshness.statement : s
      if startswith(coalesce(s.sid, ""), "ListExtra")
    ]) == 2
    error_message = "one listing grant per extra bucket"
  }
}

run "parameter_buckets_reach_the_lambdas_and_the_grant" {
  command = apply

  module {
    source = "../modules/observability"
  }

  variables {
    extra_objects      = [{ bucket_arn = "arn:aws:s3:::resolved", key = "status/p.json" }]
    extra_bucket_names = { "/example/consumer/bucket" = "resolved" }
  }

  assert {
    condition = one([
      for s in data.aws_iam_policy_document.freshness.statement : s.resources
      if s.sid == "ReadExtraObjects"
    ]) == toset(["arn:aws:s3:::resolved/status/p.json"])
    error_message = "the grant is on the resolved bucket and key"
  }

  assert {
    condition = (
      aws_lambda_function.freshness.environment[0].variables.WATCH_BUCKETS == jsonencode({ "/example/consumer/bucket" = "resolved" })
      && aws_lambda_function.daily_report.environment[0].variables.WATCH_BUCKETS == jsonencode({ "/example/consumer/bucket" = "resolved" })
      && aws_lambda_function.freshness.environment[0].variables.LAKE_ROOT == "s3://test-lake"
    )
    error_message = "both Lambdas get the map and keep their other variables"
  }
}

run "without_parameters_the_environment_is_unchanged" {
  command = apply

  module {
    source = "../modules/observability"
  }

  assert {
    condition = (
      jsonencode(aws_lambda_function.freshness.environment[0].variables) == jsonencode({ LAKE_ROOT = "s3://test-lake" })
      && jsonencode(aws_lambda_function.daily_report.environment[0].variables) == jsonencode({
        LAKE_ROOT            = "s3://test-lake"
        ALERTS_TOPIC_ARN     = ""
        ACTIONS_TOPIC_ARN    = ""
        INGEST_FUNCTION_NAME = "ercot-ingest"
        INGEST_LOG_GROUP     = "/aws/lambda/ercot-ingest"
        ALARM_PREFIX         = "ercot"
      })
    )
    error_message = "the Lambdas environments are exactly what they were before the field existed"
  }
}
