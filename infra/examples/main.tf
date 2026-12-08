# The whole stack from one root: storage, compute, observability and, optionally, the CI roles.
# config.yaml is the single source of products, schedules and the extra objects the freshness
# and report Lambdas read, so adding a product never touches Terraform.

data "aws_caller_identity" "current" {
  # The one data source that always exists, so config.yaml is checked on every plan.
  lifecycle {
    precondition {
      condition     = length(local.extra_entry_errors) == 0
      error_message = "extra_watches / report_sections in config.yaml: ${join("; ", local.extra_entry_errors)}"
    }
  }
}

locals {
  config = yamldecode(file("${path.module}/${var.config_path}"))

  products = { for k, p in local.config.products : k => { schedule = p.schedule } }

  # The version the deployed code writes, read from the library so it cannot drift.
  contract_version = regex(
    "CONTRACT_VERSION: Final = \"([^\"]+)\"",
    file("${path.module}/${var.contract_path}"),
  )[0]

  account_id = data.aws_caller_identity.current.account_id

  # Objects outside curated/ and manifests/ the freshness and report Lambdas read: keys are
  # relative to the lake root unless the entry names its own bucket, either literally
  # (`bucket`) or as the SSM parameter that holds it (`bucket_parameter`).
  extra_entries = concat(
    try(local.config.extra_watches, []),
    try(local.config.report_sections, []),
  )

  extra_parameters = toset([for o in local.extra_entries : o.bucket_parameter if try(o.bucket_parameter, null) != null])

  # Parameter name -> bucket name, resolved here so the grant names the real bucket and the
  # Lambdas need no SSM access. A changed parameter value reaches both at the next apply.
  extra_bucket_names = { for name, p in data.aws_ssm_parameter.extra_bucket : name => nonsensitive(p.value) }

  # An entry names at most one bucket source; both is ambiguous. An entry with neither reads
  # the lake's own bucket. A parameter that cannot be read fails the plan: it never falls back.
  extra_entry_errors = concat([
    for o in local.extra_entries :
    "${try(o.name, o.title)}: give bucket or bucket_parameter, not both"
    if try(o.bucket, null) != null && try(o.bucket_parameter, null) != null
    ], [
    for w in try(local.config.extra_watches, []) :
    "${w.name}: owner is required for a watch outside the lake's bucket"
    if(try(w.bucket, null) != null || try(w.bucket_parameter, null) != null) && try(w.owner, null) == null
  ])

  # One alarm per watch. An entry that reads another bucket must name its owner (the repository
  # that owns the object); on the lake's own bucket the owner defaults to this lake.
  watches = {
    for w in try(local.config.extra_watches, []) : w.name => {
      limit = w.stale_after_min
      owner = try(w.owner, "ercot-pit-lake")
      key   = w.key
      field = w.field
    }
  }

  extra_objects = [
    for o in local.extra_entries : {
      bucket_arn = (
        try(o.bucket_parameter, null) != null ? "arn:aws:s3:::${local.extra_bucket_names[o.bucket_parameter]}" :
        try(o.bucket, null) != null ? "arn:aws:s3:::${o.bucket}" :
        module.storage.lake_bucket_arn
      )
      key = o.key
    }
  ]
}

data "aws_ssm_parameter" "extra_bucket" {
  for_each = local.extra_parameters

  name = each.key
}

module "storage" {
  source = "../modules/storage"

  name_prefix                    = var.name_prefix
  account_id                     = local.account_id
  region                         = var.region
  contract_version               = local.contract_version
  raw_ia_after_days              = var.raw_ia_after_days
  noncurrent_version_expire_days = var.noncurrent_version_expire_days
}

module "compute" {
  source = "../modules/compute"

  account_id      = local.account_id
  lake_bucket     = module.storage.lake_bucket
  lake_bucket_arn = module.storage.lake_bucket_arn
  state_table     = module.storage.state_table
  state_table_arn = module.storage.state_table_arn
  secret_arn      = module.storage.secret_arn
  secret_name     = module.storage.secret_name
  image_tag       = var.image_tag
  products        = local.products
}

module "observability" {
  source = "../modules/observability"

  account_id           = local.account_id
  alert_email          = var.alert_email
  slack                = var.slack
  image_uri            = module.compute.image_uri
  ingest_function_name = module.compute.ingest_function_name
  ingest_log_group     = module.compute.ingest_log_group
  ingest_log_group_arn = module.compute.ingest_log_group_arn
  lake_bucket          = module.storage.lake_bucket
  lake_bucket_arn      = module.storage.lake_bucket_arn
  schedule_group       = module.compute.schedule_group
  extra_objects        = local.extra_objects
  extra_bucket_names   = local.extra_bucket_names
  watches              = local.watches
}

module "ci" {
  source = "../modules/ci"
  count  = var.github_sub_prefix == null ? 0 : 1

  account_id          = local.account_id
  region              = var.region
  github_sub_prefixes = [var.github_sub_prefix]
  tfstate_bucket      = var.tfstate_bucket
  lake_bucket_arn     = module.storage.lake_bucket_arn
  state_table_arn     = module.storage.state_table_arn
  secret_arn          = module.storage.secret_arn
  ecr_repository_arns = [module.compute.ecr_repository_arn]
}
