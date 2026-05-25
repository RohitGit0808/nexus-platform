############################################################
# NexusPlatform — Root Terraform configuration
# Provisions: EKS, MSK (Kafka), RDS × 3, ElastiCache Redis
############################################################
terraform {
  required_version = ">= 1.7.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.40"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.27"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.12"
    }
  }

  backend "s3" {
    bucket         = "nexus-terraform-state"
    key            = "nexus-platform/terraform.tfstate"
    region         = "us-east-1"
    encrypt        = true
    dynamodb_table = "nexus-terraform-locks"
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "nexus-platform"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

# ── VPC ───────────────────────────────────────────────────────────────────────
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "5.7.0"

  name = "nexus-${var.environment}"
  cidr = var.vpc_cidr

  azs             = ["${var.aws_region}a", "${var.aws_region}b", "${var.aws_region}c"]
  private_subnets = var.private_subnet_cidrs
  public_subnets  = var.public_subnet_cidrs

  enable_nat_gateway   = true
  single_nat_gateway   = var.environment != "production"
  enable_dns_hostnames = true
  enable_dns_support   = true

  # Required for EKS
  private_subnet_tags = {
    "kubernetes.io/role/internal-elb"                      = "1"
    "kubernetes.io/cluster/nexus-${var.environment}"       = "shared"
  }
  public_subnet_tags = {
    "kubernetes.io/role/elb"                               = "1"
    "kubernetes.io/cluster/nexus-${var.environment}"       = "shared"
  }
}

# ── EKS Cluster ───────────────────────────────────────────────────────────────
module "eks" {
  source = "./modules/eks"

  cluster_name    = "nexus-${var.environment}"
  cluster_version = "1.29"
  vpc_id          = module.vpc.vpc_id
  subnet_ids      = module.vpc.private_subnets

  node_groups = {
    general = {
      instance_types = var.eks_node_instance_types
      min_size       = var.eks_min_nodes
      max_size       = var.eks_max_nodes
      desired_size   = var.eks_desired_nodes
      disk_size      = 50
    }
    compute = {
      instance_types = ["c6i.2xlarge"]
      min_size       = 0
      max_size       = 10
      desired_size   = 0
      labels         = { workload = "compute-intensive" }
      taints = [{
        key    = "workload"
        value  = "compute"
        effect = "NO_SCHEDULE"
      }]
    }
  }
}

# ── RDS (PostgreSQL per service) ──────────────────────────────────────────────
module "rds_orders" {
  source = "./modules/rds"

  identifier     = "nexus-orders-${var.environment}"
  engine_version = "16.2"
  instance_class = var.rds_instance_class
  database_name  = "orders"
  username       = "nexus"
  password       = var.db_password

  vpc_id             = module.vpc.vpc_id
  subnet_ids         = module.vpc.private_subnets
  allowed_cidr_blocks = [var.vpc_cidr]

  multi_az               = var.environment == "production"
  deletion_protection    = var.environment == "production"
  backup_retention_days  = var.environment == "production" ? 30 : 7
  performance_insights   = true
}

module "rds_inventory" {
  source = "./modules/rds"

  identifier     = "nexus-inventory-${var.environment}"
  engine_version = "16.2"
  instance_class = var.rds_instance_class
  database_name  = "inventory"
  username       = "nexus"
  password       = var.db_password

  vpc_id              = module.vpc.vpc_id
  subnet_ids          = module.vpc.private_subnets
  allowed_cidr_blocks = [var.vpc_cidr]

  multi_az              = var.environment == "production"
  deletion_protection   = var.environment == "production"
  backup_retention_days = var.environment == "production" ? 30 : 7
}

module "rds_payments" {
  source = "./modules/rds"

  identifier     = "nexus-payments-${var.environment}"
  engine_version = "16.2"
  instance_class = var.rds_instance_class
  database_name  = "payments"
  username       = "nexus"
  password       = var.db_password

  vpc_id              = module.vpc.vpc_id
  subnet_ids          = module.vpc.private_subnets
  allowed_cidr_blocks = [var.vpc_cidr]

  multi_az              = var.environment == "production"
  deletion_protection   = var.environment == "production"
  backup_retention_days = var.environment == "production" ? 30 : 7
}

# ── ElastiCache Redis Cluster ─────────────────────────────────────────────────
module "elasticache" {
  source = "./modules/elasticache"

  cluster_id      = "nexus-${var.environment}"
  node_type       = var.redis_node_type
  num_cache_nodes = var.environment == "production" ? 6 : 3

  vpc_id              = module.vpc.vpc_id
  subnet_ids          = module.vpc.private_subnets
  allowed_cidr_blocks = [var.vpc_cidr]
}

# ── MSK (Managed Kafka) ───────────────────────────────────────────────────────
module "msk" {
  source = "./modules/msk"

  cluster_name   = "nexus-${var.environment}"
  kafka_version  = "3.6.0"
  broker_count   = var.environment == "production" ? 6 : 3
  instance_type  = var.kafka_instance_type

  vpc_id              = module.vpc.vpc_id
  subnet_ids          = module.vpc.private_subnets
  allowed_cidr_blocks = [var.vpc_cidr]
}
