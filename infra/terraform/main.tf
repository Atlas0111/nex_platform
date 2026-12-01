terraform {
  required_version = "= 1.11.4"
  required_providers {
    docker = {
      source  = "kreuzwerker/docker"
      version = "3.6.2"
    }
  }
}

provider "docker" {
  host = "unix:///var/run/docker.sock"
}

variable "prefix" {
  type = string
  validation {
    condition     = can(regex("^nexus-iac-[a-f0-9]{16}$", var.prefix))
    error_message = "Use an isolated nexus-iac prefix."
  }
}

variable "postgres_password" {
  type      = string
  sensitive = true
  validation {
    condition     = can(regex("^[a-f0-9]{48}$", var.postgres_password))
    error_message = "Use a fresh 48-character hexadecimal credential."
  }
}

resource "docker_network" "lab" {
  name     = var.prefix
  internal = true
}

resource "docker_image" "postgres" {
  name         = "postgres:16.6"
  keep_locally = true
}

resource "docker_image" "kafka" {
  name         = "apache/kafka:3.8.1"
  keep_locally = true
}

resource "docker_container" "postgres" {
  name  = "${var.prefix}-pg"
  image = docker_image.postgres.image_id
  env = [
    "POSTGRES_USER=nexus",
    "POSTGRES_DB=nexus",
    "POSTGRES_PASSWORD=${var.postgres_password}"
  ]
  networks_advanced {
    name = docker_network.lab.name
  }
  memory      = 768
  memory_swap = 768
}

resource "docker_container" "kafka" {
  name  = "${var.prefix}-kafka"
  image = docker_image.kafka.image_id
  env   = ["KAFKA_HEAP_OPTS=-Xms256m -Xmx512m"]
  networks_advanced {
    name = docker_network.lab.name
  }
  memory      = 1536
  memory_swap = 1536
}
