terraform {
  backend "s3" {
    bucket       = "cdebite-tfstate-454199085321"
    key          = "bootstrap/terraform.tfstate"
    region       = "eu-central-1"
    profile      = "cdebite-dev"
    encrypt      = true
    use_lockfile = true

    allowed_account_ids = ["454199085321"]
  }
}