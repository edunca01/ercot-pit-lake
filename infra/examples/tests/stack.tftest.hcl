# The example root against a mocked AWS provider: nothing is created and no credentials are
# needed. `apply` here only computes values, so assertions can see ARNs and names.

mock_provider "aws" {
  source = "./tests"
}

variables {
  name_prefix = "test"
}

run "defaults" {
  command = apply

  assert {
    condition     = output.lake_bucket == "test-lake-123456789012"
    error_message = "the bucket is <prefix>-lake-<account id>"
  }

  assert {
    condition     = length(output.schedules) == length(yamldecode(file("../../config.yaml")).products)
    error_message = "every product in config.yaml gets exactly one schedule"
  }

  assert {
    condition = alltrue([
      for k, p in yamldecode(file("../../config.yaml")).products : output.schedules[k] == p.schedule
    ])
    error_message = "schedules come verbatim from config.yaml"
  }

  assert {
    condition = output.alarm_names == [
      "ercot-data-stale",
      "ercot-daily-report-invocation-errors",
      "ercot-watch-battery-paper-run-stale",
      "ercot-watch-forecaster-dam-published-stale",
    ]
    error_message = "the lake's two alarms, and one per watch in config.yaml"
  }

  assert {
    condition     = module.compute.image_uri == "123456789012.dkr.ecr.us-east-1.amazonaws.com/ercot-ingest@sha256:0000000000000000000000000000000000000000000000000000000000000000"
    error_message = "the Lambdas run an image pinned by digest, never a tag"
  }

  assert {
    condition = output.ssm_parameters == tolist([
      "/ercot-pit-lake/contract_version",
      "/ercot-pit-lake/lake_bucket",
      "/ercot-pit-lake/lake_bucket_arn",
      "/ercot-pit-lake/lake_read_policy_arn",
      "/ercot-pit-lake/region",
    ])
    error_message = "consumers find the lake through these parameters"
  }

  assert {
    condition     = can(regex("^[0-9]+\\.[0-9]+\\.[0-9]+$", local.contract_version))
    error_message = "the contract version is read from the library as SemVer"
  }

  assert {
    condition     = output.ci_roles == null
    error_message = "no CI roles without a GitHub subject"
  }
}

run "ci_roles_need_a_state_bucket" {
  command = plan

  variables {
    github_sub_prefix = "repo:owner/repo"
  }

  expect_failures = [var.tfstate_bucket]
}

run "with_ci" {
  command = apply

  variables {
    github_sub_prefix = "repo:owner/repo"
    tfstate_bucket    = "test-tfstate"
  }

  assert {
    condition     = output.ci_roles != null
    error_message = "the CI roles exist when a GitHub subject is given"
  }
}

run "extra_objects_from_config" {
  command = apply

  variables {
    config_path = "tests/fixtures/config.yaml"
  }

  assert {
    condition     = length(output.schedules) == 2
    error_message = "products come from the configured file"
  }

  assert {
    condition = local.extra_objects == [
      { bucket_arn = "arn:aws:s3:::test-lake-123456789012", key = "status/heartbeat.json" },
      { bucket_arn = "arn:aws:s3:::other-bucket", key = "status/other.json" },
      { bucket_arn = "arn:aws:s3:::other-bucket", key = "reports/daily.json" },
    ]
    error_message = "watch and section keys resolve against the lake unless they name a bucket"
  }
}

run "extra_objects_by_parameter" {
  command = apply

  variables {
    config_path = "tests/fixtures/parameter.yaml"
  }

  override_data {
    target = data.aws_ssm_parameter.extra_bucket["/example/consumer/bucket"]
    values = {
      value = "resolved-consumer-bucket"
    }
  }

  assert {
    condition = local.extra_objects == [
      { bucket_arn = "arn:aws:s3:::test-lake-123456789012", key = "status/heartbeat.json" },
      { bucket_arn = "arn:aws:s3:::resolved-consumer-bucket", key = "manifests/x/latest.json" },
      { bucket_arn = "arn:aws:s3:::resolved-consumer-bucket", key = "reports/x/daily.json" },
      { bucket_arn = "arn:aws:s3:::other-bucket", key = "reports/y.json" },
    ]
    error_message = "the grant names the bucket the parameter holds, and never the lake's own"
  }

  assert {
    condition     = local.extra_bucket_names == { "/example/consumer/bucket" = "resolved-consumer-bucket" } && length(local.extra_parameters) == 1
    error_message = "one lookup per distinct parameter"
  }
}

run "no_parameter_no_lookup_no_variable" {
  command = apply

  variables {
    config_path = "tests/fixtures/config.yaml"
  }

  assert {
    condition     = length(data.aws_ssm_parameter.extra_bucket) == 0 && length(local.extra_bucket_names) == 0 && length(local.extra_entry_errors) == 0
    error_message = "entries with a literal bucket (or none) change nothing: no lookup, nothing resolved"
  }
}

run "both_bucket_forms_fail" {
  command = plan

  variables {
    config_path = "tests/fixtures/both.yaml"
  }

  assert {
    condition     = local.extra_entry_errors == ["ambiguous: give bucket or bucket_parameter, not both"]
    error_message = "the ambiguous entry is named"
  }

  expect_failures = [data.aws_caller_identity.current]
}

run "watches_come_from_config" {
  command = apply

  variables {
    config_path = "tests/fixtures/parameter.yaml"
  }

  override_data {
    target = data.aws_ssm_parameter.extra_bucket["/example/consumer/bucket"]
    values = {
      value = "resolved-consumer-bucket"
    }
  }

  assert {
    condition = local.watches == {
      "in-lake"      = { limit = 30, owner = "ercot-pit-lake", key = "status/heartbeat.json", field = "last_run" }
      "by-parameter" = { limit = 40, owner = "a-consumer", key = "manifests/x/latest.json", field = "at" }
    }
    error_message = "one watch per entry, the owner defaulting to this lake on the lake's own bucket"
  }

  assert {
    condition     = output.alarm_names == ["ercot-data-stale", "ercot-daily-report-invocation-errors", "ercot-watch-by-parameter-stale", "ercot-watch-in-lake-stale"]
    error_message = "one alarm per watch, named from the watch"
  }
}

run "a_watch_elsewhere_needs_an_owner" {
  command = plan

  variables {
    config_path = "tests/fixtures/no-owner.yaml"
  }

  override_data {
    target = data.aws_ssm_parameter.extra_bucket["/example/consumer/bucket"]
    values = {
      value = "resolved-consumer-bucket"
    }
  }

  assert {
    condition = local.extra_entry_errors == [
      "elsewhere: owner is required for a watch outside the lake's bucket",
      "by-parameter: owner is required for a watch outside the lake's bucket",
    ]
    error_message = "each watch outside the lake's bucket without an owner is named"
  }

  expect_failures = [data.aws_caller_identity.current]
}
