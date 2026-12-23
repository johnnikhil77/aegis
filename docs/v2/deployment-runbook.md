# AEGIS v2: Deployment Runbook (staging)

Status: **prepared, not executed.** No Google Cloud resource has been created and none has been
contacted. The image was tested on a local computer ([`deploy/local_check.py`](../../deploy/local_check.py)).
The Terraform files pass `terraform validate`, which checks names and types only, not whether Google
accepts them. The `gcloud` commands below come from the documentation and have not been run.

A person runs every step. Nothing here is automated, and CI has no access (S16).

---

## 1. What would be created

| Resource | Setting | Why |
|---|---|---|
| Cloud SQL, PostgreSQL 17, `aegis` | `db-g1-small`, one zone, 10 GB SSD (at most 20), 7 backups | The coordination store. No SLA at this size: staging only |
| Cloud Run worker pool `aegis-workers` | 1 instance (0 to 2), 1 vCPU, 1 GiB | Claims and runs the work |
| Cloud Run service `aegis-api` | 0 to 1 instance, IAP on | Submit, approve, watch |
| Cloud Run job `aegis-admin` | Only when someone starts it | Database set-up |
| Pub/Sub | 2 topics, 2 subscriptions | Wake-ups, malformed messages |
| Secret Manager | 5 secrets, one region | Database URLs, Gemini key |
| Artifact Registry `aegis` | Keeps 5 images | The image |
| Log bucket `aegis-audit-anchors` | 400 days | Audit anchors outside the database |
| 2 alerts, by email | Malformed messages, errors | |

## 2. What it costs

List prices read on 2026-12-23 for Iowa (`us-central1`), in US dollars, for a month of 730 hours. Tax
and currency conversion are extra. **Check them again before deploying.**

| Item | Calculation | Per month |
|---|---|---|
| 1 worker, always on | 1 vCPU at $0.000011244/s and 1 GiB at $0.000001235/s, less the free allowance | $27.57 |
| Database | `db-g1-small` at $0.035/h | $25.55 |
| Database disk and backups | 10 GB SSD, about 5 GB of backups | $2.10 |
| API, Pub/Sub, secrets, logs, image | Within the free allowances at staging volume | about $0 |
| **Total** | | **about $55** |

* A second worker adds $32.80. A standby database (`REGIONAL`) adds about $27.
* **Paused** (`worker_count = 0` and the database stopped): about $9, for disk, backups and the idle IP address.
* **After `terraform destroy`:** nothing, except the anchor log bucket if it was locked.
* **Not included:** the Gemini API. On a free-tier key it costs nothing, within its limits.
* The free allowances are per billing account: other projects may already use them.

Budget alert (step 1): $70. It sends an email. It does **not** stop anything.

## 3. Who may do what

| Identity | May | May not |
|---|---|---|
| `aegis-api` | Connect to the database as `aegis_api`; publish wake-ups; read its own database URL | Claim runs, run tools, read the Gemini key |
| `aegis-worker` | Connect as `aegis_worker` and `aegis_readonly`; publish and receive wake-ups; read those two URLs and the Gemini key | Approve anything (the database refuses it), read the API's or owner's URL |
| `aegis-admin` | Connect as the database owner; read the four database URLs | Run by itself: a person starts the job |
| Pub/Sub's own agent | Move malformed messages to the dead-letter topic | |
| IAP's own agent | Call the API service | |
| `users` | Open the API through IAP: submit, watch, cancel | Approve, unless also listed as approvers |
| `approvers` | Also approve or deny, but not approve their own runs | |

* No service account has a key. No role is granted to `allUsers`. Tests check both (`test_the_deployment_*`).
* `roles/cloudsql.client` applies to the whole project. Hence a **project used only for AEGIS**.
* **Project owners and editors can bypass all of this**, for example by starting the admin job with other
  arguments. Keep that list short. Locking the anchor bucket is what limits them, and it cannot be undone.
* Every request to the API must carry IAP's signature, which the API checks itself. If IAP is switched
  off by mistake, nobody gets in.

## 4. Decisions before deploying

| # | Decision | Suggestion |
|---|---|---|
| 1 | Project id and region | A new project; `us-central1` |
| 2 | Monthly limit | $70 budget alert |
| 3 | Users and approvers | With one person only, `allow_self_approval = true` is needed. That removes the second pair of eyes: staging only |
| 4 | Gemini key | A key of its own, not the one from development |
| 5 | Lock the anchor bucket? | Not in staging: it is irreversible |
| 6 | Signed approval decisions (security model §5) | Defer: the database roles already stop a worker from approving |

## 5. Steps

Use Cloud Shell, which has `gcloud`, `terraform` and `docker`.

1. **Project.** Create it, link billing, and create the budget alert in the console first (Billing, Budgets & alerts).
2. **Base resources.** This starts the billing for the database.
   ```
   cd deploy/terraform
   cp terraform.tfvars.example terraform.tfvars   # fill in
   gcloud services enable cloudresourcemanager.googleapis.com serviceusage.googleapis.com
   terraform init
   terraform plan -out base.tfplan                # read it
   terraform apply base.tfplan
   ```
   Terraform's state is a local file. Keep it, or move it to a private bucket. It holds no passwords.
   If a grant to a `gcp-sa-pubsub` agent fails because that account does not exist yet, create it with
   `gcloud beta services identity create --service=pubsub.googleapis.com` and apply again.
3. **Secret values.** They go straight to Secret Manager, never into a file or Terraform.
   ```
   END=$(terraform output -raw database_url_ending)
   add() { printf 'postgresql://%s:%s@%s' "$2" "$3" "$END" | gcloud secrets versions add "$1" --data-file=-; }
   add aegis-db-api-url      aegis_api_login    "$(openssl rand -hex 24)"
   add aegis-db-worker-url   aegis_worker_login "$(openssl rand -hex 24)"
   add aegis-db-readonly-url aegis_reader_login "$(openssl rand -hex 24)"
   PW=$(openssl rand -hex 24)
   gcloud sql users set-password postgres --instance=aegis --password="$PW"
   add aegis-db-owner-url    postgres           "$PW"; unset PW
   read -rs KEY; printf %s "$KEY" | gcloud secrets versions add aegis-gemini-api-key --data-file=-; unset KEY
   ```
4. **Image.** Build from a clean checkout of the tested commit.
   ```
   REPO=$(terraform output -raw image_repository); cd ../..
   docker build -f deploy/Dockerfile -t aegis:local . && python3 deploy/local_check.py
   gcloud auth configure-docker us-central1-docker.pkg.dev
   docker tag aegis:local "$REPO:$(git rev-parse --short HEAD)" && docker push "$REPO:$(git rev-parse --short HEAD)"
   ```
   Put the digest that `docker push` prints into `image`.
5. **Sign-in page.** In a project without an organization, Google wants the OAuth consent screen set up in
   the console before IAP works on Cloud Run: audience *External*, and add the users.
6. **Applications, without workers.** Set `deploy_apps = true` and `worker_count = 0`, then plan and apply.
   If the grant to the `gcp-sa-iap` agent fails: `gcloud beta services identity create --service=iap.googleapis.com`.
7. **Database.** Both can be repeated safely.
   ```
   gcloud run jobs execute aegis-admin --region us-central1 --wait
   gcloud run jobs execute aegis-admin --region us-central1 --wait --args=seed
   ```
8. **Workers.** Set `worker_count = 1`, plan and apply.
9. **First check.** Open `terraform output api_url`. Then try a private window with an account that is not in
   `users`: it must be refused.

## 6. Drills (the exit criteria of Phase 7)

| Drill | How | Expected |
|---|---|---|
| Approval | Submit a task that needs one; approve as someone else | The audit log shows both email addresses |
| Refusals | Own approval; a user who is not an approver; an account that is not a user | 403, 403, IAP's refusal page |
| Scale-in | `worker_count = 0` during a run, then 1 | Run QUEUED within 10 s, later SUCCEEDED, `failures` unchanged |
| Worker death | Deploy during a run with `--drain-budget 60` | Killed after 10 s; another worker takes over when the lease ends |
| Database restart | `gcloud sql instances restart aegis` | Workers reconnect; no run is lost |
| Pub/Sub down | Remove the worker's subscriber grant for 5 minutes | Runs still finish, by polling |
| Malformed message | Publish `hello` to the topic | Dead-letter topic; alert email; no worker error |
| Audit | Export the anchors (below), then `aegis audit verify --anchors FILE` | Verified |
| Live model | The 8 live evals against staging | 8/8 |

```
gcloud logging read 'jsonPayload.event="audit.anchor"' --bucket=aegis-audit-anchors --location=us-central1 \
  --view=_AllLogs --order=asc --format=json | jq -c '.[].jsonPayload' > anchors.jsonl
```
`aegis audit verify` must run where it can reach both that file and the database, for example in Cloud Shell
through the Cloud SQL Auth Proxy.

## 7. Going back

| Situation | Do |
|---|---|
| Stop everything now | `worker_count = 0` and apply. Runs stay queued |
| Bad version | Set `image` to the previous digest and apply. The schema did not change in this phase |
| Leaked password | `gcloud secrets versions add` with a new one, run the admin job, then deploy again so that instances read it |
| Leaked Gemini key | Delete it in AI Studio first, then add a new version and deploy again |
| Damaged data | Restore a backup, or a point in time, into a **new** instance. Compare its audit log with the exported anchors |
| Pause | `worker_count = 0`, then `gcloud sql instances patch aegis --activation-policy=NEVER` |
| Remove everything | `database_deletion_protection = false`, apply, then `terraform destroy`. **This deletes the database and its backups** |

## Sources

[Cloud Run prices](https://cloud.google.com/run/pricing), [Cloud SQL prices](https://cloud.google.com/sql/pricing),
[Pub/Sub prices](https://cloud.google.com/pubsub/pricing), [Secret Manager prices](https://cloud.google.com/secret-manager/pricing),
[Artifact Registry prices](https://cloud.google.com/artifact-registry/pricing), [Logging prices](https://cloud.google.com/products/observability/pricing),
[IAP on Cloud Run](https://docs.cloud.google.com/run/docs/securing/identity-aware-proxy-cloud-run),
[IAP signed headers](https://docs.cloud.google.com/iap/docs/signed-headers-howto),
[container contract](https://docs.cloud.google.com/run/docs/container-contract),
[worker pool scaling](https://docs.cloud.google.com/run/docs/configuring/workerpools/manual-scaling),
[Cloud SQL from Cloud Run](https://docs.cloud.google.com/sql/docs/postgres/connect-run),
[Cloud SQL users](https://docs.cloud.google.com/sql/docs/postgres/users),
[stopping an instance](https://docs.cloud.google.com/sql/docs/postgres/start-stop-restart-instance),
[Pub/Sub access control](https://docs.cloud.google.com/pubsub/docs/access-control),
[dead-letter topics](https://docs.cloud.google.com/pubsub/docs/dead-letter-topics),
[structured logs](https://docs.cloud.google.com/logging/docs/structured-logging), [log buckets](https://docs.cloud.google.com/logging/docs/buckets).
