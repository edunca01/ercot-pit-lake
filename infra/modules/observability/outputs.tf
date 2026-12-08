output "alerts_topic_arn" {
  value = aws_sns_topic.alerts.arn
}

output "actions_topic_arn" {
  value = aws_sns_topic.actions.arn
}

output "alarm_names" {
  value = concat(
    [
      aws_cloudwatch_metric_alarm.data_stale.alarm_name,
      aws_cloudwatch_metric_alarm.report_failed.alarm_name,
    ],
    [for k in sort(keys(aws_cloudwatch_metric_alarm.watch_stale)) : aws_cloudwatch_metric_alarm.watch_stale[k].alarm_name],
  )
}

output "freshness_function_name" {
  value = aws_lambda_function.freshness.function_name
}

output "report_function_name" {
  value = aws_lambda_function.daily_report.function_name
}
