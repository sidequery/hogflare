# Cloudflare Access for Hogflare admin

Use a dedicated hostname such as `admin.example.com` for the entire admin UI and reviewer API. Keep SDK capture, remote flag evaluation, recorder downloads and other SDK traffic on the existing ingest hostname. Both hostnames can route to the same Worker. The Access application covers every path on the admin hostname, and the Worker's reviewer middleware validates Access identity even when reached through another route.

### Set up the edge

Run Terraform in this directory using a Cloudflare API token configured in the normal provider environment. It needs permission to manage Access applications and policies in the account and the Worker's custom domain in its zone. Choose an unused admin hostname in a Cloudflare-managed zone, or import the corresponding existing resources into Terraform state before applying. Keep Terraform state in your deployment's protected state storage.

```hcl
# admin.tfvars
account_id     = "<account ID>"
zone_id        = "<zone ID>"
worker_name    = "hogflare"
admin_hostname = "admin.example.com"
allowed_emails = ["reviewer@example.com", "publisher@example.com"]
# access_group_ids      = ["<existing Access group UUID>"]
# identity_provider_ids = ["<existing IdP UUID>", "<another IdP UUID>"]
# service_token_ids     = ["<existing Access service token UUID>"]
```

```sh
terraform init
terraform plan -var-file=admin.tfvars -out=admin.tfplan
terraform apply admin.tfplan
terraform output -raw application_audience
```

The human policy admits only the listed addresses or members of the listed Access groups. By default, the application offers the identity providers configured in your Cloudflare One account. Set `identity_provider_ids` to restrict the chooser. Google, Microsoft Entra ID, GitHub, and configured OIDC or SAML providers can all supply the signed identity. Manage provider credentials in Cloudflare One. [Cloudflare identity providers](https://developers.cloudflare.com/cloudflare-one/integrations/identity-providers/)

### Connect the Worker

Set `HOGFLARE_ACCESS_TEAM_DOMAIN` to your Cloudflare One team domain, `HOGFLARE_ACCESS_AUD` to the Terraform output, and `POSTHOG_API_KEY` to the deployment's project. Set `HOGFLARE_ACCESS_PUBLISHERS` to a comma-separated list of exact email addresses permitted to change project state. An admitted human outside that list receives viewer access. Deploy the Worker with these settings before directing reviewers to the admin hostname.

For an automated migration or qualification, create an Access service token and enable its resource UUID in `service_token_ids`. Give authorized publishing clients the origin publisher role using `HOGFLARE_ACCESS_PUBLISHER_SERVICE_TOKENS` and the token's **client ID**. The token secret belongs in the calling process's secret store. The client presents `CF-Access-Client-Id` and `CF-Access-Client-Secret` only to the admin origin. [Cloudflare service tokens](https://developers.cloudflare.com/cloudflare-one/access-controls/service-credentials/service-tokens/)
