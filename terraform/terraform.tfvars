aws_region  = "us-west-2"
environment = "dev"
instance_type = "t3.micro"

ssh_public_key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIEb97qCwWMEL4AlG2sZudvWFtwaWz0b25K6aPVBiac5B kv-store"

# Get your IP: curl ifconfig.me
allowed_ssh_cidr    = ["75.85.70.213/32"]
allowed_client_cidr = ["75.85.70.213/32"]
