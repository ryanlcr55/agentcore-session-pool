# Keeps AgentCore sessions warm in a pool shared through Redis: a schedule runs one
# Keeper tick a minute in a Lambda function (handler.py). enabled = false creates
# nothing. Only one tick ever runs at a time: the function's reserved concurrency is 1.

locals {
  count       = var.enabled ? 1 : 0
  runtime_arn = try(var.pool_config.runtime.arn, "")
  in_vpc      = length(var.subnet_ids) > 0
  config = merge(var.pool_config, {
    keep_warm = { min_free = var.min_free, lead_s = var.lead_s }
  })
}

data "aws_caller_identity" "current" {
  count = local.count
}

resource "aws_iam_role" "function" {
  count = local.count
  name  = var.name
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "function" {
  count = local.count
  name  = "keep-warm"
  role  = aws_iam_role.function[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [
        {
          # ping and stop sessions; the endpoint is checked as well as the runtime
          Effect   = "Allow"
          Action   = ["bedrock-agentcore:InvokeAgentRuntime", "bedrock-agentcore:StopRuntimeSession"]
          Resource = [local.runtime_arn, "${local.runtime_arn}/runtime-endpoint/*"]
        },
        {
          # session timeouts set to "auto" are read from the runtime
          Effect   = "Allow"
          Action   = "bedrock-agentcore:GetAgentRuntime"
          Resource = local.runtime_arn
        },
      ],
      var.redis_url_secret_arn == null ? [] : [{
        Effect   = "Allow"
        Action   = "secretsmanager:GetSecretValue"
        Resource = var.redis_url_secret_arn
      }],
    )
  })
}

resource "aws_iam_role_policy_attachment" "logs" {
  count      = local.count
  role       = aws_iam_role.function[0].name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy_attachment" "vpc" {
  count      = var.enabled && local.in_vpc ? 1 : 0
  role       = aws_iam_role.function[0].name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"
}

resource "aws_cloudwatch_log_group" "function" {
  count             = local.count
  name              = "/aws/lambda/${var.name}"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "keeper" {
  count            = local.count
  function_name    = var.name
  role             = aws_iam_role.function[0].arn
  filename         = var.lambda_zip
  source_code_hash = filebase64sha256(var.lambda_zip)
  handler          = "handler.handler"
  runtime          = var.python_runtime
  architectures    = [var.architecture]
  memory_size      = 256
  timeout          = 50 # under a minute: the next tick is due by then

  reserved_concurrent_executions = 1 # never two ticks at once

  environment {
    variables = merge(
      {
        POOL_CONFIG = jsonencode(local.config)
        POOL_NAME   = var.pool_name
      },
      var.redis_url == null ? {} : { POOL_REDIS_URL = var.redis_url },
      var.redis_url_secret_arn == null ? {} : { POOL_REDIS_URL_SECRET_ARN = var.redis_url_secret_arn },
    )
  }

  dynamic "vpc_config" {
    for_each = local.in_vpc ? [1] : []
    content {
      subnet_ids         = var.subnet_ids
      security_group_ids = var.security_group_ids
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.function,
    aws_iam_role_policy_attachment.logs,
    aws_iam_role_policy_attachment.vpc,
  ]

  lifecycle {
    precondition {
      condition     = (var.redis_url == null) != (var.redis_url_secret_arn == null)
      error_message = "Set exactly one of redis_url and redis_url_secret_arn."
    }
    precondition {
      condition     = local.runtime_arn != "" && try(var.pool_config.runtime.region, "") != ""
      error_message = "pool_config.runtime needs arn and region."
    }
  }
}

# The schedule invokes the function asynchronously. A call that finds the last tick
# still running is throttled, and Lambda tries it again for up to the event's maximum
# age: it runs late, right after that tick, or is dropped. A tick that fails is not
# run again: the next one is a minute away.
resource "aws_lambda_function_event_invoke_config" "keeper" {
  count                        = local.count
  function_name                = aws_lambda_function.keeper[0].function_name
  maximum_event_age_in_seconds = 60
  maximum_retry_attempts       = 0
}

resource "aws_iam_role" "schedule" {
  count = local.count
  name  = "${var.name}-schedule"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current[0].account_id } }
    }]
  })
}

resource "aws_iam_role_policy" "schedule" {
  count = local.count
  name  = "invoke-keeper"
  role  = aws_iam_role.schedule[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "lambda:InvokeFunction"
      Resource = aws_lambda_function.keeper[0].arn
    }]
  })
}

resource "aws_scheduler_schedule" "keeper" {
  count                        = local.count
  name                         = var.name
  schedule_expression          = var.schedule_expression
  schedule_expression_timezone = var.schedule_timezone

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.keeper[0].arn
    role_arn = aws_iam_role.schedule[0].arn

    retry_policy {
      maximum_event_age_in_seconds = 60
      maximum_retry_attempts       = 0
    }
  }
}
