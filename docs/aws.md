# AWS: the lakehouse on S3, Glue and Athena with Terraform

Phase 7 puts the Iceberg Silver table on AWS:
- the data and metadata go to S3;
- AWS Glue Data Catalog replaces the local REST catalog;
- Athena is the SQL engine.

The pipeline code doesn't change: the same loader and write-audit-publish code writes either catalog, chosen by
one environment variable. Terraform creates and destroys all of the AWS side.

Everything is billed per use. Nothing runs continuously: no MWAA, no EMR, no RDS, no NAT gateway, no
instances. See [Cost](#cost) for the numbers.

```text
local (Compose)                                   AWS (Terraform: infra/terraform)
RustFS silver/ ──► pipeline.lakehouse.wap ──┬──► REST catalog + RustFS     (ICEBERG_CATALOG=rest, default)
                   (PyIceberg)              └──► Glue Data Catalog + S3    (ICEBERG_CATALOG=glue)
                                                         │
                                                         └──► Athena (workgroup statcast, read-only analyst role)
```

## Concepts, as they are used here

**Terraform**
- **Provider.** A plugin that translates Terraform resources into one platform's API calls. Here that's
  `hashicorp/aws`, pinned to `~> 6.75.0`. Terraform itself is pinned to `~> 1.17.0`, and the
  `.terraform.lock.hcl` files record the exact provider build and its checksums for Linux, macOS and Windows. A
  machine or CI run can't silently get a different provider.
- **State.** Terraform's record of which real resources it manages (resource address → AWS id and attributes).
  It's how a later run knows "this bucket already exists, change nothing". Here it is **remote**:
  - The state is an object in an S3 bucket, `envs/dev/terraform.tfstate`. It's versioned, encrypted and
    reachable only over TLS, not a file on one laptop.
  - `use_lockfile = true` turns on S3-native locking: while one plan or apply runs it holds
    `terraform.tfstate.tflock`, and a second run waits. Two applies can't interleave and corrupt the state.
    (Before Terraform 1.10 this needed a DynamoDB table.)
- **Bootstrap.** Remote state needs a bucket before Terraform can use it. So `infra/terraform/bootstrap` is a
  tiny root module with local state that creates only the state bucket. `envs/dev` keeps its state in that
  bucket.
- **Plan vs apply.**
  - `plan` reads the state and AWS, then prints the exact changes (create, update, replace, destroy) without
    making any.
  - `apply tfplan` makes exactly the changes in that saved plan, and fails if the world changed since.
  - The rule here: a person reads the plan before every apply, and CI only ever plans.
- **Modules.** Reusable folders of resources with inputs and outputs:
  - `modules/storage` is one hardened bucket. It's used three times, so no bucket can miss a protection.
  - `modules/catalog` is the Glue database and Athena workgroup.
  - `modules/iam` is the roles and policies.
  - `envs/dev` is the root module that wires them together. A `prod` would be another root reusing them.

**AWS identity**
- **IAM roles and policies.**
  - A role is an identity with no permanent password or key. Someone assumes it and gets credentials that
    expire within an hour.
  - Its **trust policy** says who may assume it.
  - Its **permissions policy** says what it can do. Anything not allowed is denied.
- **Least privilege.** Each role gets only what its job needs, scoped to this project's ARNs:

  | Role | Can | Can't |
  |---|---|---|
  | `statcast-pipeline` | List, read and write the Bronze and warehouse buckets; delete only in the warehouse (Iceberg's file cleanup); read the one Glue database and create or update tables in it | Read or write any other bucket (including the Terraform state); delete Bronze; drop tables; touch other Glue databases; use Athena |
  | `statcast-analyst` | Run Athena queries in the `statcast` workgroup; read the Glue database and the warehouse; write Athena's result files under `athena/` in the results bucket | Write the warehouse, Bronze or the catalog; use another workgroup |
  | `statcast-ci-plan` | Read the project's bucket settings (not their objects), Glue, Athena, IAM roles and the budget; read the state; write only the state lock file | Change anything; read data |
- **OIDC (OpenID Connect).** GitHub Actions gives each job a short-lived token signed by GitHub, saying "repo X,
  pull request". AWS trusts GitHub's issuer (`aws_iam_openid_connect_provider`), checks the signature, and if
  the role's trust conditions match, returns 1-hour credentials:
  - the audience is `sts.amazonaws.com`;
  - the subject is exactly `repo:<owner>/<repo>:pull_request`.

  No AWS access key is stored in GitHub, so there's nothing to leak or rotate.

**Storage and query services**
- **Glue Data Catalog as the Iceberg catalog.**
  - For an Iceberg table, Glue stores the pointer to the current `metadata.json` in S3.
  - A commit swaps that pointer only if nobody else moved it first (optimistic locking): the same atomic swap
    the local REST catalog does.
  - Branches and snapshots live in the Iceberg metadata, so write-audit-publish works unchanged.
  - Terraform creates the database but not the table. The table's schema and snapshots are the pipeline's
    data, and Terraform would otherwise fight every commit.
- **Athena.** Serverless Trino/Presto SQL over S3, billed per byte scanned: $5 per TB, with a 10 MB minimum per
  query. The `statcast` workgroup forces results into the results bucket and cancels any query scanning more
  than 1 GB ($0.005).

## What Terraform creates

**`bootstrap` (7 resources, local state):**
- The `statcast-tfstate-<account>` bucket.
- Its versioning, SSE-S3 encryption, public-access block, owner-enforced ownership (ACLs off), TLS-only
  policy, and a lifecycle rule. The lifecycle rule keeps the last 10 state versions and expires older ones
  after 90 days.

**`envs/dev` (31 resources, state in the bootstrap bucket):**

| Resource | Details |
|---|---|
| 3 buckets via `modules/storage`, 7 resources each | Each gets SSE-S3 encryption, all four public-access blocks, ACLs off, versioning, a TLS-only policy and lifecycle rules:<br>• `-bronze`: Standard-IA after 90 days, old versions expire after 30 days<br>• `-warehouse`: old versions expire after 30 days<br>• `-athena-results`: results expire after 7 days<br>All three abort incomplete uploads after 7 days. |
| `aws_glue_catalog_database` | `statcast_silver`, location `s3://<warehouse>/statcast_silver.db` |
| `aws_athena_workgroup` | `statcast`: engine v3, enforced result location (SSE-S3), 1 GB per-query cutoff |
| 3 roles + 3 inline policies | `statcast-pipeline`, `statcast-analyst`, `statcast-ci-plan` (see the table above) |
| `aws_iam_openid_connect_provider` | `token.actions.githubusercontent.com`, audience `sts.amazonaws.com` |
| `aws_budgets_budget` | $5 per month. It emails when actual spend passes 80% ($4) and when the forecast exceeds $5. |

The bucket names contain the account id, which makes them globally unique without a random suffix. The account
id and the budget email never appear in the repository:
- the email comes from `terraform.tfvars` (gitignored) or `TF_VAR_budget_email`;
- the state bucket name comes from `backend.hcl` (gitignored).

## Cost

| Item | Price | This project | Per month |
|---|---|---|---|
| S3 Standard storage | $0.023 / GB-month | One month of Silver as Iceberg: 117,333 pitches, a few MB to ~20 MB with metadata | < $0.001 |
| S3 requests | $0.005 per 1,000 PUTs, $0.0004 per 1,000 GETs | A one-month load is a few hundred PUTs; queries a few thousand GETs | < $0.01 |
| Glue Data Catalog | First million objects and million requests a month free | 1 database, 1 table, a few hundred requests | $0 |
| Athena | $5 / TB scanned, 10 MB minimum per query | A dozen verification queries at ≤ 10 MB each | < $0.001 |
| IAM roles, OIDC provider | Free | | $0 |
| AWS Budgets | First two budgets free | 1 | $0 |
| KMS | Not used: SSE-S3 is free; a customer-managed key would be $1 a month | | $0 |
| **Total** | | | **well under $0.05** |

Nothing in the stack accrues cost while idle, except storage of a few MB.

## Setup: credentials, never in the repository

Terraform and the pipeline use your local AWS CLI configuration. Prefer IAM Identity Center (SSO):
`aws configure sso`, then `aws sso login --profile statcast-admin`. Long-lived access keys are discouraged; if
you use them, they stay in `~/.aws/credentials`. Nothing in this repository or in GitHub holds a key.

`~/.aws/config`:

```ini
[profile statcast-admin]          # runs Terraform: an SSO permission set (or user) that can manage S3, Glue,
sso_session = my-sso              #   Athena, IAM roles and Budgets in this account
sso_account_id = <account id>
sso_role_name = AdministratorAccess
region = us-east-2

[profile statcast-pipeline]       # the pipeline's role: assumed from the admin profile
role_arn = arn:aws:iam::<account id>:role/statcast-pipeline
source_profile = statcast-admin
region = us-east-2

[profile statcast-analyst]        # the read-only Athena role
role_arn = arn:aws:iam::<account id>:role/statcast-analyst
source_profile = statcast-admin
region = us-east-2
```

Terraform needs no installation: [scripts/terraform.sh](../scripts/terraform.sh) runs the pinned
`hashicorp/terraform:1.17.3` image with the repository and `~/.aws` (read-only) mounted.

## Runbook

```sh
export AWS_PROFILE=statcast-admin

# 1. Bootstrap the state bucket (once)
scripts/terraform.sh bootstrap init
scripts/terraform.sh bootstrap plan -out=tfplan       # read it
scripts/terraform.sh bootstrap apply tfplan

# 2. The stack
cp infra/terraform/envs/dev/backend.hcl.example infra/terraform/envs/dev/backend.hcl          # fill in the bucket
cp infra/terraform/envs/dev/terraform.tfvars.example infra/terraform/envs/dev/terraform.tfvars  # email, repo
scripts/terraform.sh envs/dev init -backend-config=backend.hcl
scripts/terraform.sh envs/dev plan -out=tfplan        # read it
scripts/terraform.sh envs/dev apply tfplan
scripts/terraform.sh envs/dev output pipeline_env

# 3. Write a month of Silver to the AWS Iceberg table with the existing write-audit-publish code
docker compose --profile lakehouse run --rm -v ~/.aws:/root/.aws:ro \
  -e ICEBERG_CATALOG=glue -e ICEBERG_TABLE=statcast_silver.pitches \
  -e LAKEHOUSE_WAREHOUSE=s3://statcast-<account id>-warehouse -e LAKEHOUSE_AWS_PROFILE=statcast-pipeline \
  lakehouse pipeline.lakehouse.wap --start-date 2026-04-01 --end-date 2026-04-30
```

Silver is still read from RustFS. Only the Iceberg writes go to AWS, signed with the pipeline role's
temporary credentials. The catalog code passes those credentials explicitly, so the RustFS keys in the
container's environment are never sent to AWS ([catalog.py](../pipeline/lakehouse/catalog.py); unit tests in
[tests/test_catalog_switch.py](../tests/test_catalog_switch.py)).

## CI

[.github/workflows/terraform.yml](../.github/workflows/terraform.yml) runs on changes under `infra/terraform`:
- **fmt and validate**, always. This needs no AWS credentials.
- **plan**, on pull requests from this repository, once three things are set in the GitHub repository:
  - the variable `AWS_PLAN_ROLE_ARN` (the `ci_plan_role_arn` output);
  - the variable `TF_STATE_BUCKET`;
  - the secret `BUDGET_EMAIL`.

  The plan job authenticates through OIDC and writes a summary of the plan to the job page.

CI never applies.

## Tear down

```sh
export AWS_PROFILE=statcast-admin
scripts/terraform.sh envs/dev plan -destroy -out=destroy.tfplan     # read it: 31 to destroy
scripts/terraform.sh envs/dev apply destroy.tfplan
```

The Bronze and warehouse buckets aren't force-destroyed by default. If they still hold objects, the destroy stops
there rather than deleting data. Either empty them first, or set `force_destroy_buckets = true` and apply that
change before destroying. The Athena results bucket is always force-destroyed, since it holds only scratch
results.

Removing the state bucket itself is a separate, deliberate step: run the same plan -destroy and apply in
`bootstrap` after emptying the bucket of every state version.

## Verification

Pending the first apply.
