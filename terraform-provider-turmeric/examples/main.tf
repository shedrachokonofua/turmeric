terraform {
  required_providers {
    turmeric = {
      source  = "tofu.home.shdr.ch/so/turmeric"
      version = "~> 0.1"
    }
  }
}

provider "turmeric" {
  endpoint   = "https://turmeric.example.com"
  managed_by = "opentofu"
}

resource "turmeric_project" "web" {
  org_id  = var.org_id
  slug    = "web-app"
  name    = "Web App"
  origins = ["https://app.example.com"]

  settings = {
    timezone       = "UTC"
    retention_days = 30
    consent_mode   = "opt_in"
    remote_config = {
      replay      = true
      sample_rate = 1.0
    }
  }
}

resource "turmeric_edge_credential" "web" {
  project_id = turmeric_project.web.id
  name       = "web-edge"
}

resource "turmeric_definition" "signup" {
  project_id = turmeric_project.web.id
  kind       = "virtual-events"
  name       = "signup_completed"
  definition_json = jsonencode({
    matchers = [
      {
        event   = "form_submit"
        filters = []
      }
    ]
  })
}

resource "turmeric_alert" "error_spike" {
  project_id   = turmeric_project.web.id
  name         = "Frontend Error Spike"
  metric       = "error_count"
  operator     = "gt"
  threshold    = 25
  window_hours = 1
}

resource "turmeric_scanner" "checkout_friction" {
  project_id = turmeric_project.web.id
  name       = "Checkout Friction Scout"
  kind       = "frustration"
  prompt     = "Identify sessions with rage clicks or 5xx API failures on /checkout."
}

variable "org_id" {
  type = string
}
