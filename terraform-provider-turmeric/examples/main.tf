terraform {
  required_providers {
    turmeric = {
      source  = "registry.opentofu.org/shedrachokonofua/turmeric"
      version = "~> 1.0"
    }
  }
}

provider "turmeric" {
  endpoint   = "https://turmeric.example.com"
  managed_by = "opentofu"
}

resource "turmeric_project" "web" {
  org_id = var.org_id
  slug   = "web-app"
  name   = "Web App"
}

resource "turmeric_definition" "sdk_config" {
  project_id = turmeric_project.web.id
  kind       = "sdk_config"
  name       = "default"
  spec_json = jsonencode({
    capture_network = true
    capture_replay  = true
    capture_vitals  = true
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
