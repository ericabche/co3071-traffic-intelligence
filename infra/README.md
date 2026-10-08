# Infrastructure — Person 1

Terraform for the AWS stack: VPC across two availability zones,
Kafka broker (EC2), Spot worker instances, RDS.

Never commit `*.tfstate`, `.terraform/` or `*.tfvars` — the root
`.gitignore` covers these, but check `git status` before committing.