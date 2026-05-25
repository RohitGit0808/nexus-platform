output "eks_cluster_endpoint" {
  description = "EKS cluster API server endpoint"
  value       = module.eks.cluster_endpoint
  sensitive   = true
}

output "eks_cluster_name" {
  description = "EKS cluster name"
  value       = module.eks.cluster_name
}

output "rds_orders_endpoint" {
  description = "Orders database connection endpoint"
  value       = module.rds_orders.endpoint
  sensitive   = true
}

output "rds_inventory_endpoint" {
  value    = module.rds_inventory.endpoint
  sensitive = true
}

output "rds_payments_endpoint" {
  value    = module.rds_payments.endpoint
  sensitive = true
}

output "redis_cluster_endpoint" {
  description = "ElastiCache Redis cluster endpoint"
  value       = module.elasticache.primary_endpoint
  sensitive   = true
}

output "kafka_bootstrap_brokers" {
  description = "MSK Kafka bootstrap broker string"
  value       = module.msk.bootstrap_brokers_tls
  sensitive   = true
}

output "vpc_id" {
  value = module.vpc.vpc_id
}
