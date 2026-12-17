output "function_name" {
  description = "The Lambda function that runs the ticks; null when disabled. Alarm on its Errors metric."
  value       = one(aws_lambda_function.keeper[*].function_name)
}

output "schedule_name" {
  description = "The EventBridge schedule; null when disabled."
  value       = one(aws_scheduler_schedule.keeper[*].name)
}
