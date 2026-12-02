terraform {
  required_version = ">= 1.7"
  required_providers {
    cloudflare = {
      source  = "cloudflare/cloudflare"
      version = "5.29.0"
    }
  }
}

variable "account_id" {
  type = string
}

variable "zone_id" {
  type = string
}

variable "worker_name" {
  type = string
}

variable "admin_hostname" {
  type        = string
  description = "Dedicated admin hostname in the zone. SDKs use a separate hostname."
  validation {
    condition     = can(regex("^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$", var.admin_hostname))
    error_message = "Use an exact DNS hostname without a path or wildcard."
  }
}

variable "allowed_emails" {
  type    = set(string)
  default = []
}

variable "access_group_ids" {
  type    = set(string)
  default = []
}

variable "identity_provider_ids" {
  type        = set(string)
  default     = null
  description = "Null offers the identity providers configured in the Cloudflare One account."
}

variable "service_token_ids" {
  type        = set(string)
  default     = []
  description = "Existing Access service token resource IDs for approved machine clients."
}

resource "cloudflare_zero_trust_access_policy" "reviewers" {
  account_id = var.account_id
  name       = "Hogflare reviewers on ${var.admin_hostname}"
  decision   = "allow"
  include = concat(
    [for address in sort(var.allowed_emails) : { email = { email = address } }],
    [for id in sort(var.access_group_ids) : { group = { id = id } }]
  )
  lifecycle {
    precondition {
      condition     = length(var.allowed_emails) + length(var.access_group_ids) > 0
      error_message = "Specify the email addresses or Access groups allowed to use the admin."
    }
  }
}

resource "cloudflare_zero_trust_access_policy" "machine_clients" {
  count      = length(var.service_token_ids) > 0 ? 1 : 0
  account_id = var.account_id
  name       = "Hogflare machine clients on ${var.admin_hostname}"
  decision   = "non_identity"
  include    = [for id in sort(var.service_token_ids) : { service_token = { token_id = id } }]
}

resource "cloudflare_zero_trust_access_application" "admin" {
  account_id                 = var.account_id
  name                       = "Hogflare admin on ${var.admin_hostname}"
  type                       = "self_hosted"
  domain                     = var.admin_hostname
  allowed_idps               = var.identity_provider_ids
  auto_redirect_to_identity  = false
  http_only_cookie_attribute = true
  session_duration           = "12h"
  policies = concat(
    [for p in cloudflare_zero_trust_access_policy.machine_clients : { id = p.id, precedence = 1 }],
    [{ id = cloudflare_zero_trust_access_policy.reviewers.id, precedence = 1 + length(cloudflare_zero_trust_access_policy.machine_clients) }]
  )
}

resource "cloudflare_workers_custom_domain" "admin" {
  account_id = var.account_id
  zone_id    = var.zone_id
  service    = var.worker_name
  hostname   = var.admin_hostname
  depends_on = [cloudflare_zero_trust_access_application.admin]
}

output "application_audience" {
  description = "Set HOGFLARE_ACCESS_AUD on the Worker to this application audience."
  value       = cloudflare_zero_trust_access_application.admin.aud
}
