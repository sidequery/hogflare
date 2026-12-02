mock_provider "cloudflare" {}

variables {
  account_id     = "00000000000000000000000000000001"
  zone_id        = "00000000000000000000000000000002"
  worker_name    = "hogflare-test"
  admin_hostname = "admin.example.com"
  allowed_emails = ["reviewer@example.com"]
}

run "whole_admin_hostname" {
  command = plan
  assert {
    condition     = cloudflare_zero_trust_access_application.admin.domain == var.admin_hostname && cloudflare_workers_custom_domain.admin.hostname == var.admin_hostname
    error_message = "Both the edge policy and the Worker must cover the entire admin hostname."
  }
  assert {
    condition     = cloudflare_zero_trust_access_policy.reviewers.decision == "allow" && length(cloudflare_zero_trust_access_policy.machine_clients) == 0
    error_message = "Machine clients must be explicitly admitted."
  }
}

run "group_and_machine_client" {
  command = plan
  variables {
    allowed_emails    = []
    access_group_ids  = ["77a83342-4bc4-45cb-8bdb-71aa8c999a12"]
    service_token_ids = ["bd5e9fe1-b203-4a7d-8352-f5acbdd2b3f8"]
  }
  assert {
    condition     = cloudflare_zero_trust_access_policy.machine_clients[0].decision == "non_identity" && length(cloudflare_zero_trust_access_application.admin.policies) == 2
    error_message = "The application must attach the selected machine client and human policies."
  }
}

run "empty_human_policy" {
  command = plan
  variables {
    allowed_emails = []
  }
  expect_failures = [cloudflare_zero_trust_access_policy.reviewers]
}
