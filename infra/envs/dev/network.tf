data "aws_availability_zones" "available" {
  state = "available"
}

# Dedicated minimal VPC (no NAT Gateway, no ALB, no VPC endpoints -> $0/week per docs/architecture.md §8).
# trivy:ignore:AVD-AWS-0178 VPC Flow Logs are omitted in Tier 1 to stay inside the $20/week cost model (docs/architecture.md §8).
resource "aws_vpc" "main" {
  cidr_block           = "10.0.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name = "${var.project}-${var.environment}-vpc"
  }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "${var.project}-${var.environment}-igw"
  }
}

resource "aws_subnet" "public" {
  vpc_id                  = aws_vpc.main.id
  cidr_block              = "10.0.1.0/24"
  availability_zone       = data.aws_availability_zones.available.names[0]
  map_public_ip_on_launch = false

  tags = {
    Name = "${var.project}-${var.environment}-public"
  }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "${var.project}-${var.environment}-public-rt"
  }
}

resource "aws_route" "public_default" {
  route_table_id         = aws_route_table.public.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.main.id
}

resource "aws_route_table_association" "public" {
  subnet_id      = aws_subnet.public.id
  route_table_id = aws_route_table.public.id
}

# Lock down the VPC default security group so nothing accidentally inherits open rules.
resource "aws_default_security_group" "default" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "${var.project}-${var.environment}-default-sg-unused"
  }
}

data "aws_ec2_managed_prefix_list" "cloudfront_origin_facing" {
  name = "com.amazonaws.global.cloudfront.origin-facing"
}

# Origin-locked security group for the single EC2 node: inbound port 8000 strictly from CloudFront, zero SSH, zero 0.0.0.0/0 ingress.
# Note: keep `description` unchanged to avoid forcing in-place replacement of the live SG.
resource "aws_security_group" "node" {
  name        = "nse-node-sg"
  description = "Egress-only security group for the news-search-engine EC2 node (zero inbound rules)."
  vpc_id      = aws_vpc.main.id

  tags = {
    Name = "nse-node-sg"
  }
}

resource "aws_vpc_security_group_ingress_rule" "node_cloudfront_origin" {
  security_group_id = aws_security_group.node.id
  description       = "Allow inbound HTTP from AWS CloudFront origin-facing servers to the API container on port 8000."
  prefix_list_id    = data.aws_ec2_managed_prefix_list.cloudfront_origin_facing.id
  from_port         = 8000
  to_port           = 8000
  ip_protocol       = "tcp"

  tags = {
    Name = "nse-node-ingress-cloudfront"
  }
}

# trivy:ignore:AVD-AWS-0104 Egress 443/0.0.0.0/0 is required for fetching arbitrary publisher feeds/pages and reaching AWS APIs/SSM/ECR without a NAT Gateway or paid VPC endpoints (docs/architecture.md §7, §8).
resource "aws_vpc_security_group_egress_rule" "node_https" {
  security_group_id = aws_security_group.node.id
  description       = "Allow outbound HTTPS to publisher feeds/pages and AWS APIs."
  cidr_ipv4         = "0.0.0.0/0"
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"

  tags = {
    Name = "nse-node-egress-https"
  }
}

# trivy:ignore:AVD-AWS-0104 Egress 80/0.0.0.0/0 is required for fetching publisher feeds/pages served over HTTP or redirecting to HTTPS (docs/architecture.md §7, §8).
resource "aws_vpc_security_group_egress_rule" "node_http" {
  security_group_id = aws_security_group.node.id
  description       = "Allow outbound HTTP to publisher feeds/pages."
  cidr_ipv4         = "0.0.0.0/0"
  from_port         = 80
  to_port           = 80
  ip_protocol       = "tcp"

  tags = {
    Name = "nse-node-egress-http"
  }
}

resource "aws_vpc_security_group_egress_rule" "node_dns_udp" {
  security_group_id = aws_security_group.node.id
  description       = "Allow outbound DNS (UDP) to VPC AmazonProvidedDNS resolver."
  cidr_ipv4         = "${cidrhost(aws_vpc.main.cidr_block, 2)}/32"
  from_port         = 53
  to_port           = 53
  ip_protocol       = "udp"

  tags = {
    Name = "nse-node-egress-dns-udp"
  }
}

resource "aws_vpc_security_group_egress_rule" "node_dns_tcp" {
  security_group_id = aws_security_group.node.id
  description       = "Allow outbound DNS (TCP) to VPC AmazonProvidedDNS resolver."
  cidr_ipv4         = "${cidrhost(aws_vpc.main.cidr_block, 2)}/32"
  from_port         = 53
  to_port           = 53
  ip_protocol       = "tcp"

  tags = {
    Name = "nse-node-egress-dns-tcp"
  }
}

resource "aws_vpc_security_group_egress_rule" "node_ntp" {
  security_group_id = aws_security_group.node.id
  description       = "Allow outbound NTP to Amazon Time Sync Service."
  cidr_ipv4         = "169.254.169.123/32"
  from_port         = 123
  to_port           = 123
  ip_protocol       = "udp"

  tags = {
    Name = "nse-node-egress-ntp"
  }
}
