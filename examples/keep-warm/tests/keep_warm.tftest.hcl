# terraform test: plans and applies against a mock AWS provider, so nothing is created
# and no credentials are needed.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "111122223333" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::111122223333:role/mock" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:ap-northeast-1:111122223333:function:mock" }
  }
}

variables {
  lambda_zip = "handler.py" # any file: only its hash is read
  pool_config = {
    runtime = { arn = "arn:aws:bedrock-agentcore:ap-northeast-1:111122223333:runtime/demo-abc", region = "ap-northeast-1" }
    pool    = { capacity = 100, max_new_sessions_per_s = 20 }
  }
  pool_name = "demo"
  min_free  = 10
  redis_url = "rediss://cache.example:6379/0"
}

run "enabled" {
  command = apply

  variables {
    schedule_expression = "cron(* 8-17 ? * MON-FRI *)"
    schedule_timezone   = "Asia/Taipei"
  }

  assert {
    condition     = aws_lambda_function.keeper[0].reserved_concurrent_executions == 1
    error_message = "two ticks must never run at once"
  }
  assert {
    condition     = jsondecode(aws_lambda_function.keeper[0].environment[0].variables.POOL_CONFIG).keep_warm == { min_free = 10, lead_s = 120 }
    error_message = "keep_warm is passed to the function"
  }
  assert {
    condition     = aws_lambda_function.keeper[0].environment[0].variables.POOL_REDIS_URL == "rediss://cache.example:6379/0"
    error_message = "the Redis address is passed to the function"
  }
  assert {
    condition     = aws_scheduler_schedule.keeper[0].schedule_expression_timezone == "Asia/Taipei"
    error_message = "the schedule keeps its time zone"
  }
  assert {
    condition     = aws_lambda_function_event_invoke_config.keeper[0].maximum_retry_attempts == 0
    error_message = "a failed tick is not run again"
  }
  assert {
    condition     = jsondecode(aws_iam_role.schedule[0].assume_role_policy).Statement[0].Condition.StringEquals["aws:SourceAccount"] == "111122223333"
    error_message = "the schedule's role trusts only this account's scheduler"
  }
  assert {
    condition     = length(aws_iam_role_policy_attachment.vpc) == 0
    error_message = "outside a VPC there is no VPC policy"
  }
}

run "disabled_creates_nothing" {
  command = plan

  variables {
    enabled     = false
    pool_config = {}
  }

  assert {
    condition = (length(aws_lambda_function.keeper) + length(aws_scheduler_schedule.keeper) + length(aws_iam_role.function)
    + length(aws_iam_role.schedule) + length(aws_cloudwatch_log_group.function) + length(data.aws_caller_identity.current)) == 0
    error_message = "enabled = false creates nothing"
  }
}

run "secret_in_a_vpc" {
  command = apply

  variables {
    redis_url            = null
    redis_url_secret_arn = "arn:aws:secretsmanager:ap-northeast-1:111122223333:secret:redis"
    subnet_ids           = ["subnet-1"]
    security_group_ids   = ["sg-1"]
  }

  assert {
    condition     = aws_lambda_function.keeper[0].environment[0].variables.POOL_REDIS_URL_SECRET_ARN == "arn:aws:secretsmanager:ap-northeast-1:111122223333:secret:redis"
    error_message = "the secret is named, not read, by Terraform"
  }
  assert {
    condition     = !contains(keys(aws_lambda_function.keeper[0].environment[0].variables), "POOL_REDIS_URL")
    error_message = "no address in the environment when a secret holds it"
  }
  assert {
    condition     = contains([for s in jsondecode(aws_iam_role_policy.function[0].policy).Statement : s.Action], "secretsmanager:GetSecretValue")
    error_message = "the function may read the secret"
  }
  assert {
    condition     = length(aws_iam_role_policy_attachment.vpc) == 1
    error_message = "in a VPC the function may create its network interfaces"
  }
}

run "min_free_above_20_is_refused" {
  command = plan

  variables {
    min_free = 21
  }

  expect_failures = [var.min_free]
}

run "both_redis_settings_are_refused" {
  command = plan

  variables {
    redis_url_secret_arn = "arn:aws:secretsmanager:ap-northeast-1:111122223333:secret:redis"
  }

  expect_failures = [aws_lambda_function.keeper]
}

run "a_runtime_is_required" {
  command = plan

  variables {
    pool_config = { pool = { capacity = 10 } }
  }

  expect_failures = [aws_lambda_function.keeper]
}
