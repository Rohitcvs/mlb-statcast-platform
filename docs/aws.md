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

Terraform and the pipeline use your local AWS CLI configuration. `scripts/terraform.sh` uses the profile
`statcast-admin` unless `AWS_PROFILE` says otherwise. Prefer IAM Identity Center (SSO):
`aws configure sso`, then `aws sso login --profile statcast-admin`. Long-lived access keys are discouraged; if
you use them, they stay in `~/.aws/credentials`. Nothing in this repository or in GitHub holds a key.

`~/.aws/config`:

The deployment below used an IAM user's access key for `statcast-admin` (kept in `~/.aws/credentials`); an SSO
profile is a drop-in replacement and needs no key at all.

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

# 3. Write a month of Silver to the AWS Iceberg table with the existing loader and write-audit-publish code.
#    A new table's first load goes straight to main (WAP needs a snapshot on main to branch from); every later
#    range is staged on a branch, audited, and published.
G="-v $HOME/.aws:/root/.aws:ro -e ICEBERG_CATALOG=glue -e ICEBERG_TABLE=statcast_silver.pitches \
   -e LAKEHOUSE_WAREHOUSE=s3://statcast-<account id>-warehouse -e LAKEHOUSE_AWS_PROFILE=statcast-pipeline"
docker compose --profile lakehouse run --rm --no-deps $G lakehouse pipeline.lakehouse.load_iceberg \
  --start-date 2026-04-01 --end-date 2026-04-15
docker compose --profile lakehouse run --rm --no-deps $G lakehouse pipeline.lakehouse.wap \
  --start-date 2026-04-16 --end-date 2026-04-30
docker compose --profile lakehouse run --rm --no-deps $G lakehouse pipeline.lakehouse.reconcile \
  --season 2026 --start-date 2026-04-01 --end-date 2026-04-30 --engine pyiceberg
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

## Pausing and resuming

Since 2026-12-20 the stack keeps running, but the `statcast-admin` access key is **deactivated**. While paused:
- Nothing on the laptop can change or read the stack. That covers `statcast-admin`, and also `statcast-pipeline`
  and `statcast-analyst`, which sign in through it.
- The stack keeps costing only its storage, and the $5 budget alert stays on.
- GitHub's `terraform plan` job is unaffected, because it signs in through OIDC, not this key.

To resume:
1. Sign in to the AWS console as the root user.
2. Go to **IAM > Users > statcast-admin > Security credentials**.
3. Set the access key to **Active**.
4. Check it: `aws sts get-caller-identity --profile statcast-admin` should show account 596639491788 again.

To pause again, set the key back to Inactive, from the same console page or with
`aws iam update-access-key --user-name statcast-admin --access-key-id <id> --status Inactive`.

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

## Verification (2026-12-20, account 596639491788, us-east-2)

**Apply.** The bootstrap was applied first: 7 resources, the state bucket `statcast-tfstate-596639491788`. Then
`envs/dev` was initialised against that bucket and planned again; it was the same 31 resources as the reviewed
preview. Its apply added **31, changed 0, destroyed 0**. The pipeline and analyst roles were both assumed from
`statcast-admin` (`assumed-role/statcast-pipeline/...`, `assumed-role/statcast-analyst/...`).

### 1. One month of 2026 Silver in the AWS Iceberg table, reconciled with Gold

Silver was read from RustFS and written to `statcast_silver.pitches` through Glue, signed as `statcast-pipeline`:

| Step | Code | Result |
|---|---|---|
| April 1–15 | `load_iceberg` (first load, straight to main) | 15 days, **58,814** pitches, 2 min 32 s; main at snapshot `6596510500653962782` |
| April 16–30 | `wap`: write to branch `audit-2026-04-16`, audit, publish | **58,519** pitches; **75 audit checks, 0 failures**; fast-forwarded main to `2132057166330619208`; 4 min 27 s |
| Reconcile | `reconcile --engine pyiceberg`, April window | Iceberg **117,333 pitches in 392 games**, Gold 117,333 in 392; **0 games differ** |

The table is 112 objects, 6.7 MB, in `s3://statcast-596639491788-warehouse/statcast_silver.db/pitches/`.

### 2. Athena (as `statcast-analyst`, workgroup `statcast`)

```sql
SELECT count(*) AS pitches, count(DISTINCT game_pk) AS games, min(game_date) AS first_day, max(game_date) AS last_day
FROM pitches;
-- 117333 | 392 | 2026-04-01 | 2026-04-30          scanned 8,540 bytes, 815 ms

SELECT pitch_type, count(*) AS pitches, round(avg(release_speed), 1) AS avg_velo
FROM pitches
WHERE game_date BETWEEN DATE '2026-04-01' AND DATE '2026-04-30' AND pitch_type IS NOT NULL
GROUP BY pitch_type ORDER BY pitches DESC LIMIT 5;
-- FF 35350 94.5 | SI 19162 93.9 | SL 15113 86.1 | CH 13384 86.0 | ST 9972 82.6     scanned 206,652 bytes, 811 ms
```

The count query needed only 8.5 KB: Athena answered it from Parquet footers and Iceberg metadata. The second
read two columns, about 200 KB. Both are billed at Athena's **10 MB minimum: $0.00005 per query**.

### 3. Access-denied tests

Every attempt outside a role's policy was refused (AWS CLI exit 1 or 254, `AccessDenied`/`AccessDeniedException`):

| Role | Attempt | Result |
|---|---|---|
| analyst | put an object into the warehouse | denied |
| analyst | put an object into Bronze | denied |
| analyst | delete a file under the table's location | denied |
| analyst | `glue delete-table` statcast_silver.pitches | denied |
| analyst | `glue update-database` | denied |
| analyst | list the Bronze bucket | denied |
| analyst | Athena `DELETE FROM pitches WHERE ...` | FAILED: `PERMISSION_DENIED ... not authorized to perform: s3:PutObject` |
| pipeline | list the Terraform state bucket | denied |
| pipeline | read `envs/dev/terraform.tfstate` | denied (403) |
| pipeline | list the Athena results bucket | denied |
| pipeline | `glue delete-table` | denied |
| pipeline | `glue create-database` other_db | denied |
| pipeline | Athena `StartQueryExecution` | denied |
| pipeline | delete an object from Bronze | denied |
| pipeline | put into Bronze, list the warehouse (controls) | allowed, as designed |

The test object was then removed with the admin profile, versions included, so Bronze is empty again.

### 4. Time travel on the AWS table

```sql
SELECT count(*), count(DISTINCT game_pk), max(game_date) FROM pitches FOR VERSION AS OF 6596510500653962782;
-- 58814 | 197 | 2026-04-15      the table right after the April 1-15 load, before the WAP publish

SELECT count(*) FROM pitches FOR TIMESTAMP AS OF TIMESTAMP '2026-12-20 06:48:00 UTC';
-- 33751                         mid-way through the first load (one snapshot per day)

SELECT snapshot_id, committed_at, operation FROM "pitches$snapshots" ORDER BY committed_at DESC LIMIT 3;
-- 2132057166330619208 06:53:05 append | 5635400626273826551 06:52:43 append | ...
```

### 5. Actual cost

The `statcast-monthly` budget is in place: $5.00 limit, notifications ACTUAL > 80% and FORECASTED > 100% to
an EMAIL subscriber. At the time of writing it reported **$0.00** actual spend (AWS refreshes budget spend
a few times a day, so the day's usage appears later). From the usage itself:
- S3: 6.7 MB stored and a few hundred requests.
- Athena: 6 queries at the 10 MB minimum, $0.0003.
- Glue: within its free tier.

The total is **well under one cent**. The Cost Explorer API wasn't used, because it charges $0.01 per request.

### 6. Teardown

| Check | Result |
|---|---|
| `plan -destroy` in envs/dev | **0 to add, 0 to change, 31 to destroy**: the budget, 3 × 7 bucket resources, 2 catalog resources (Glue database and Athena workgroup) and 7 IAM resources, exactly what was created |
| `plan -destroy` in bootstrap | 7 to destroy |
| A normal plan right after (`-detailed-exitcode`) | exit 0: no drift |

The warehouse now holds the table, and `force_destroy_buckets` is false by default. A real destroy would
therefore stop at that bucket rather than delete data, as designed:
1. Empty it, or apply `force_destroy_buckets = true`.
2. Destroy.

Deleting the Glue database also deletes the `pitches` table entry. The pipeline created that entry, not
Terraform.
