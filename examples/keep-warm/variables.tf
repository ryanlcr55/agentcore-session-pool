variable "enabled" {
  description = "false creates nothing, so nothing is kept warm and nothing is spent on it."
  type        = bool
  default     = true
}

variable "name" {
  description = "Name of the function, its role and its schedule."
  type        = string
  default     = "agentcore-keep-warm"
}

variable "lambda_zip" {
  description = "Path to the function's zip: handler.py with agentcore-session-pool[aws,redis] installed next to it (see the top of handler.py)."
  type        = string
}

variable "pool_config" {
  description = "The configuration the application's pool uses (runtime, pool, session), e.g. yamldecode(file(\"config.yaml\")). Capacity and the new-session rate must be the same as the application's: they are shared through Redis."
  type        = any
}

variable "pool_name" {
  description = "The name the application gives its RedisStore."
  type        = string
}

variable "min_free" {
  description = "How many idle sessions to keep lendable while the schedule runs. A tick starts the missing ones one after another, about 2 s each, and must finish within the function's 50 s: hence at most 20."
  type        = number

  validation {
    condition     = var.min_free >= 1 && var.min_free <= 20 && floor(var.min_free) == var.min_free
    error_message = "min_free must be a whole number from 1 to 20; to keep nothing warm, set enabled = false."
  }
}

variable "lead_s" {
  description = "Ping an idle session this long before it would stop being lendable. Keep it above the time between two runs of the schedule."
  type        = number
  default     = 120
}

variable "schedule_expression" {
  description = "When to run a tick, e.g. \"rate(1 minute)\" or \"cron(* 8-17 ? * MON-FRI *)\". Outside it nothing is kept warm and sessions idle out."
  type        = string
  default     = "rate(1 minute)"
}

variable "schedule_timezone" {
  description = "Time zone of a cron schedule_expression, e.g. \"Asia/Taipei\"."
  type        = string
  default     = "UTC"
}

variable "redis_url" {
  description = "Redis address without a password, e.g. \"rediss://my-cache.example:6379/0\". Set this or redis_url_secret_arn."
  type        = string
  default     = null
}

variable "redis_url_secret_arn" {
  description = "A Secrets Manager secret whose value is the Redis address, for one with a password."
  type        = string
  default     = null
}

variable "subnet_ids" {
  description = "Subnets from which the function reaches Redis and, through a NAT gateway or VPC endpoints, bedrock-agentcore (pings, stops), bedrock-agentcore-control (GetAgentRuntime, unless pool_config sets the session timeouts) and, with redis_url_secret_arn, secretsmanager. Empty: the function runs outside a VPC."
  type        = list(string)
  default     = []
}

variable "security_group_ids" {
  description = "Security groups for the function when subnet_ids is set."
  type        = list(string)
  default     = []
}

variable "python_runtime" {
  description = "Lambda runtime; it must match the Python the zip's packages were installed for."
  type        = string
  default     = "python3.13"
}

variable "architecture" {
  description = "arm64 or x86_64; it must match the zip's packages."
  type        = string
  default     = "arm64"
}

variable "log_retention_days" {
  description = "How long to keep the function's logs."
  type        = number
  default     = 14
}
