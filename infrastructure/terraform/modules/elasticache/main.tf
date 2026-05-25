resource "aws_elasticache_subnet_group" "this" {
  name       = "${var.cluster_id}-subnet-group"
  subnet_ids = var.subnet_ids
}

resource "aws_security_group" "redis" {
  name   = "${var.cluster_id}-redis-sg"
  vpc_id = var.vpc_id

  ingress {
    from_port   = 6379
    to_port     = 6379
    protocol    = "tcp"
    cidr_blocks = var.allowed_cidr_blocks
    description = "Redis access from VPC"
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# Redis Cluster Mode — used for Redlock (requires multiple nodes) and distributed rate limiting
resource "aws_elasticache_replication_group" "this" {
  replication_group_id = var.cluster_id
  description          = "NexusPlatform Redis cluster for Redlock + rate limiting + session cache"

  node_type            = var.node_type
  num_node_groups      = var.num_shards         # shards
  replicas_per_node_group = var.replicas_per_shard

  parameter_group_name = aws_elasticache_parameter_group.this.name
  engine_version       = "7.1"
  port                 = 6379

  subnet_group_name    = aws_elasticache_subnet_group.this.name
  security_group_ids   = [aws_security_group.redis.id]

  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  automatic_failover_enabled = var.replicas_per_shard > 0

  snapshot_retention_limit = 1
  snapshot_window          = "03:00-04:00"
  maintenance_window       = "mon:04:00-mon:05:00"

  log_delivery_configuration {
    destination      = "/nexus/redis/${var.cluster_id}"
    destination_type = "cloudwatch-logs"
    log_format       = "json"
    log_type         = "slow-log"
  }
}

resource "aws_elasticache_parameter_group" "this" {
  family = "redis7"
  name   = "${var.cluster_id}-params"

  parameter {
    name  = "maxmemory-policy"
    value = "allkeys-lru"
  }
  parameter {
    name  = "lazyfree-lazy-eviction"
    value = "yes"
  }
}

output "primary_endpoint"        { value = aws_elasticache_replication_group.this.primary_endpoint_address }
output "configuration_endpoint"  { value = aws_elasticache_replication_group.this.configuration_endpoint_address }
