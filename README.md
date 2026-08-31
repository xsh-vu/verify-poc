# IBM Verify → MongoDB Atlas

Demonstrates MongoDB Atlas replacing ZooKeeper in the IBM Verify tenant-provisioning
system across four pillars: query richness, change streams, multi-document
transactions, and nearest-node reads.

---

## Prerequisites

| Tool | Version | Install |
|---|---|---|
| Terraform | ≥ 1.6 | `brew install terraform` |
| Java | ≥ 17 | `brew install openjdk` |
| Maven | ≥ 3.9 | `brew install maven` |
| MongoDB Atlas account | — | cloud.mongodb.com |

---

## Repository layout

```
pom.xml                         Aggregator — builds agent-session then scripts-java

terraform/
  main.tf                       Atlas project ref, cluster, database user, IP access list
  variables.tf                  Input variables
  outputs.tf                    Connection string output
  terraform.tfvars.example      Copy to terraform.tfvars and fill in credentials

agent-session/                  Standalone session-heartbeat + crash-detection library
  src/main/java/com/ibm/verify/session/
    AgentSession.java     One-line facade (register/renew/close) + index setup
    SessionHeartbeat.java Register + renew a session (ZK ephemeral-node equivalent)
    SessionMonitor.java   Detects lapsed heartbeats, invokes the recovery hook
    SessionListener.java  The customer's follow-up-action hook
    SessionMonitorApp.java Ready-to-run standalone monitor process
  README.md               How to use it in an agent and as a monitor (see also HEARTBEAT.md)

scripts-java/
  pom.xml
  src/main/java/com/ibm/verify/demo/
    Seed.java           Drops and recreates all collections, seeds 20,000 tenants
    Reset.java          Resets operational state only — leaves tenants intact
    WatchWaves.java     Change stream wave orchestrator + ACID transactions
    WatchHierarchy.java Hierarchical notifications: agent → datacenter → geography
    NearestReads.java   Read preference latency comparison (primary vs. nearest)
    TaskDispatcher.java + AgentWorker/…  Consumer-group POC (uses agent-session)
```

---

## Step 1 — Deploy the cluster

```sh
cd terraform
cp terraform.tfvars.example terraform.tfvars
```

Fill in `terraform.tfvars`:

```hcl
project_id    = "YOUR_ATLAS_PROJECT_ID"
site_a_region = "AP_SOUTHEAST_1"    # primary region
site_b_region = "US_EAST_1"         # read-only replica
multi_region  = true
db_username   = "main_admin"
db_password   = "CHANGE_ME"
allowed_ip    = "YOUR_PUBLIC_IP/32"  # curl -s https://checkip.amazonaws.com
```

Export API key credentials and apply:

```sh
export MONGODB_ATLAS_PUBLIC_KEY=your_public_key
export MONGODB_ATLAS_PRIVATE_KEY=your_private_key

terraform init
terraform apply

export CONN=$(terraform output -raw mongosh_uri)
```

Tear down after the demo — the M10 bills while running:

```sh
terraform destroy
```

---

## Step 2 — Build

Build the whole reactor from the repo root (builds the `agent-session` library first,
then the demo which consumes it):

```sh
mvn -q package
# produces: agent-session/target/agent-session-1.0-SNAPSHOT.jar   (reusable library)
#           scripts-java/target/verify-demo.jar                    (runnable demo jar)
```

The `verify-demo.jar` bundles the `agent-session` classes, so the demos and the
standalone `com.ibm.verify.session.SessionMonitorApp` both run from it.

---

## Step 3 — Seed

```sh
MONGODB_URI="$CONN" java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.Seed
```

Prints actual FedRAMP / MFA / vanity percentages to confirm skew landed.

Reset between demo runs (leaves 20,000 tenants intact):

```sh
MONGODB_URI="$CONN" java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.Reset
```

---

## Step 4 — Run

### Change streams + transactions

```sh
# Happy path — waves 1 → 2 → 3 advance via change stream, each dispatched atomically
MONGODB_URI="$CONN" java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.WatchWaves

# AUTHZ fails in wave 2 — reverse-order rollback committed in one transaction
MONGODB_URI="$CONN" FAIL_AGENT=AUTHZ java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.WatchWaves

# Abort proof — rollback transaction forced to abort, zero tasks persist
MONGODB_URI="$CONN" FAIL_AGENT=AUTHZ ABORT_ROLLBACK=1 java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.WatchWaves
```

### Hierarchical notifications

```sh
# Happy path — completions bubble up: agent → datacenter → geography
MONGODB_URI="$CONN" java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.WatchHierarchy

# AUTHZ failure — error propagates up the tree, rollback commits atomically
MONGODB_URI="$CONN" FAIL_AGENT=AUTHZ java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.WatchHierarchy

# Abort proof
MONGODB_URI="$CONN" FAIL_AGENT=AUTHZ ABORT_ROLLBACK=1 java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.WatchHierarchy
```

### Nearest-node reads

```sh
# Times the same query under primary / nearest / nearest+maxStalenessSeconds
MONGODB_URI="$CONN" java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.NearestReads

# More iterations for a tighter p50
ITERATIONS=100 MONGODB_URI="$CONN" java -cp scripts-java/target/verify-demo.jar com.ibm.verify.demo.NearestReads
```

---

## Data models

### `tenants` — 20,000 documents

Core tenant record. Static during the demo. Seeded once by `Seed.java`.

```json
{
  "hostname":                    "tenant-0042",
  "primaryURL":                  "tenant-0042.dev.verify.example.com",
  "contact":                     { "id": "{enc1}contact-42" },
  "company":                     "Company_17",
  "geography":                   "NorthAmerica",
  "region":                      "us-east-1",
  "registryPasswordHash":        "Default",
  "trialExpiration":             0,
  "purchasedUserCount":          1200,
  "verifyEmployeeCount":         340,
  "verifyEligibleParticipants":  0,
  "connectEligibleParticipants": 0,
  "planAttributeOverrides":      [{ "key": "customer.type", "value": "Paid" }],
  "tenantPlans":                 ["ISV_PAID_SUBSCRIPTION", "NOTIFICATION_UNLIMITED"],
  "extendedData": [
    { "key": "partitionId",       "value": "24"    },
    { "key": "IS_FEDRAMP_TENANT", "value": "false" },
    { "key": "vanity_hostnames",  "value": "..."   }
  ],
  "planAttributes": [
    { "key": "mfa.authn",                 "value": "true"   },
    { "key": "datapower.requestRateTier", "value": "Normal" },
    { "key": "sso.enabled",               "value": "false"  },
    { "key": "user.directory",            "value": "cloud"  }
  ],
  "partNumbers": [{
    "partnumber":        "D0231ZX",
    "quantity":          1500,
    "contractStartDate": 1700000000000,
    "contractEndDate":   1800000000000,
    "plans":             ["ISV_PAID_SUBSCRIPTION_BASE", "NOTIFICATION_UNLIMITED"],
    "version":           "1.0"
  }],
  "attributeLock":         {},
  "status":                "active",
  "is_active":             true,
  "version":               "2.99",
  "createdDateTime":       1700000000000,
  "lastUpdatedDateTime":   1700000000000,
  "id":                    "550e8400-e29b-41d4-a716-446655440000"
}
```

**Indexes:**

| Index | Type | Purpose |
|---|---|---|
| `{ hostname: 1 }` | unique | 
| `{ id: 1 }` | unique |
| `{ tenantPlans: 1 }` | multikey | Plan membership queries |
| `{ geography: 1, status: 1 }` | compound | Regional active-tenant queries |
| `{ "extendedData.key": 1, "extendedData.value": 1 }` | compound | KV attribute lookup via `$elemMatch` |
| `{ "planAttributes.key": 1, "planAttributes.value": 1 }` | compound | Plan attribute lookup via `$elemMatch` |

---

### `tasks` — one document per agent per wave

Created by the wave orchestrator when a wave is dispatched. Updated by the agent
as it progresses. The change stream in `WatchWaves` and `WatchHierarchy` reacts
to `statusCode` reaching COMPLETE or FAILED.

```json
{
  "operationId":     "op-demo-001",
  "operation":       "create",
  "wave":            1,
  "owner":           "CLOUDTA",
  "statusCode":      0,
  "message":         null,
  "failedOperation": null,
  "failingAgent":    null,
  "taskCreateTime":  1700000000000,
  "agentStartTime":  0,
  "agentEndTime":    0
}
```

**Status codes:**

| Code | Meaning |
|---|---|
| `0` | UNKNOWN — task created, not yet picked up |
| `3` | STARTED |
| `2` | OPERATIONAL |
| `1` | COMPLETE |
| `-1` | FAILED |

Rollback tasks use `"operation": "rollback"` and carry `failingAgent` identifying
the agent that triggered the rollback. Rollback task inserts and the `waveState`
flip on `operations` commit in a single transaction — no partial state.

**Index:** `{ operationId: 1, wave: 1, statusCode: 1 }`

---

### `operations` — one document per provisioning operation

Drives wave progression. The orchestrator uses optimistic compare-and-swap on
`currentWave` — no lock collection.

```json
{
  "_id":             "op-demo-001",
  "tenantId":        "550e8400-e29b-41d4-a716-446655440000",
  "currentWave":     1,
  "totalWaves":      3,
  "waveAgentCounts": [3, 2, 1],
  "completedAgents": [],
  "waveState":       "in_progress",
  "updatedAt":       "2026-01-01T00:00:00Z"
}
```

**`waveState` values:** `in_progress` | `complete` | `rolled_back`

Wave advancement is a `findOneAndUpdate` gated on `{ currentWave: <expected> }`.
If two agents complete simultaneously and both attempt to advance, only the first
matches — the second receives `null` and backs off. No lock collection required.

---

### `agentHeartbeats` — liveness, ZooKeeper ephemeral node equivalent

One document per agent instance. The TTL index on `expiresAt` deletes the document
automatically when the agent stops renewing — the direct equivalent of a ZooKeeper
ephemeral node expiring on session loss.

```json
{
  "_id":           "op-demo-001:CLOUDTA",
  "operationId":   "op-demo-001",
  "agentId":       "CLOUDTA",
  "wave":          1,
  "lastRenewedAt": "2026-01-01T00:00:00Z",
  "expiresAt":     "2026-01-01T00:01:00Z"
}
```

**Index:** `{ expiresAt: 1 }` with `expireAfterSeconds: 0`

---

### `nodeStatus` — datacenter and geography rollup

Used by `WatchHierarchy`. Four documents per operation — one per datacenter and
one per geography. Written by the `tasks` change stream handler via `bubbleUp()`.
A second change stream watches `nodeStatus` and fires independently, creating the
visible cascade: agent completion → datacenter update → geography update.

```json
{
  "_id":        "op-demo-001:WDC01",
  "level":      "datacenter",
  "datacenter": "WDC01",
  "geography":  "NorthAmerica",
  "completed":  0,
  "errors":     0,
  "lastAgent":  null,
  "lastEvent":  null
}
```

```json
{
  "_id":       "op-demo-001:NorthAmerica",
  "level":     "geography",
  "geography": "NorthAmerica",
  "completed": 0,
  "errors":    0,
  "lastAgent": null,
  "lastEvent": null
}
```

**Agent → datacenter → geography mapping:**

| Agent | Datacenter | Geography |
|---|---|---|
| CLOUDTA | WDC01 | NorthAmerica |
| DPCM | WDC01 | NorthAmerica |
| ENVOPS | DAL09 | Europe |
| ATTRSVC | DAL09 | Europe |
| AUTHZ | WDC01 | NorthAmerica |
| APISEC | WDC01 | NorthAmerica |
