package com.ibm.verify.demo;

// Seed.java — Java conversion of seed.mongosh.js
//
// Drops and recreates all four collections, creates indexes,
// seeds 20,000 tenants (document shape matches production tenant schema),
// op-demo-001 operation, wave-1 tasks, and agentHeartbeats.
// PII fields (contact.id, tms_ibmid_username, tms_ibmiui, etc.) are
// replaced with synthetic enc1-style tokens and fake identifiers.
//
// Usage:
//   MONGODB_URI="$CONN" java -cp verify-demo.jar com.ibm.verify.demo.Seed

import com.mongodb.client.*;
import com.mongodb.client.model.*;
import org.bson.Document;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class Seed {

    static final String URI         = System.getenv("MONGODB_URI");
    static final String OP_ID       = "op-demo-001";
    static final int    NUM_TENANTS = 20_000;
    static final int    BATCH_SIZE  = 500;

    // ── Status pool (weighted toward active) ──────────────────────────────
    static final String[] STATUS_POOL = {
        "active","active","active","active","active","created","suspended","deleted"
    };

    // ── Geography → IC-style region ───────────────────────────────────────
    static final Map<String, String[]> GEO_REGIONS = Map.of(
        "NorthAmerica", new String[]{"ic-classic-dev-us02a", "ic-classic-prod-us01a", "ic-classic-prod-us02a"},
        "Europe",       new String[]{"ic-classic-prod-eu01a", "ic-classic-prod-eu02a"},
        "Japan",        new String[]{"ic-classic-prod-ap01a"}
    );

    // Weighted: 50 % NA, 30 % EU, 20 % JP
    static String pickGeo(int i) {
        int r = i % 10;
        if (r < 5) return "NorthAmerica";
        if (r < 8) return "Europe";
        return "Japan";
    }

    static String pickRegion(String geo, Random rng) {
        String[] pool = GEO_REGIONS.get(geo);
        return pool[rng.nextInt(pool.length)];
    }

    // ── Fake enc1 token (no real PII) ─────────────────────────────────────
    static String fakeEnc1(String seed) {
        // Produce a deterministic-looking base64-ish token; NOT real encryption
        byte[] b = (seed + "::obfuscated").getBytes();
        return "{enc1}" + Base64.getEncoder().encodeToString(b);
    }

    // ── Fake IBM-ID style username token ─────────────────────────────────
    static String fakeIbmIdToken(int i) {
        return fakeEnc1("ibmid-user-" + String.format("%07d", i));
    }

    // ── Fake TMS IBM-UI (10-char alphanumeric) ────────────────────────────
    static final String TMS_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    static String fakeTmsIbmUi(int i) {
        // Deterministic: encode index into 10 chars from the alphabet
        StringBuilder sb = new StringBuilder(10);
        int v = i;
        for (int k = 0; k < 10; k++) {
            sb.append(TMS_CHARS.charAt(v % TMS_CHARS.length()));
            v = v / TMS_CHARS.length() + (i * 3 + k);
        }
        return sb.toString();
    }

    // ── Fake group identifier (10-char) ───────────────────────────────────
    static String fakeGroupId(int i, int salt) {
        return String.format("%010d", (long) i * 7 + salt).replaceAll("0", "D").substring(0, 10);
    }

    // ── Provisioning agent wave definitions ──────────────────────────────
    static final String INITIAL_WAVES =
        "[[\"CLOUDTA\",\"DPCM\",\"ENVOPS\",\"KEYSVC\",\"RISK\",\"WEBUI\",\"ADPMGMT\",\"TEMPLATE\",\"METERING\"]," +
        "[\"ATTRSVC\",\"AUTHZ\",\"FACTORS\",\"GTA\",\"OIDC\",\"PROFILE\",\"SAML\"]," +
        "[\"APISEC\",\"AUTHBRK\"]," +
        "[\"ABSUPSVC\",\"MDMBRK\"]]";

    static final String LAST_WAVES =
        "[[\"CLOUDTA\",\"DPCM\",\"ENVOPS\",\"KEYSVC\",\"RISK\",\"WEBUI\",\"ADPMGMT\",\"TEMPLATE\",\"METERING\"]," +
        "[\"ATTRSVC\",\"AUTHZ\",\"FACTORS\",\"GTA\",\"OIDC\",\"PROFILE\",\"SAML\"]," +
        "[\"APISEC\",\"AUTHBRK\"]," +
        "[\"ABSUPSVC\",\"MDMBRK\",\"ACLC\"]]";

    // ── Subscription values ───────────────────────────────────────────────
    static final String[] SUB_VALUES = {"subscribed", "subscribed", "subscribed", "none"};

    static String pickSub(int i, int salt) { return SUB_VALUES[(i + salt) % SUB_VALUES.length]; }

    // ── Build planAttributeOverrides ─────────────────────────────────────
    static List<Document> buildPlanAttributeOverrides(boolean isTrial, int isvUnits,
                                                       String cicSub, String cigSub,
                                                       String ciaSub, String civSub) {
        return List.of(
            kv("customer.type",    isTrial ? "Trial" : "Paid"),
            kv("isv.resource.units", String.valueOf(isvUnits)),
            kv("cic.subscription", cicSub),
            kv("cig.subscription", cigSub),
            kv("cia.subscription", ciaSub),
            kv("civ.subscription", civSub)
        );
    }

    // ── Build tenantPlans ─────────────────────────────────────────────────
    static List<String> buildTenantPlans(boolean isTrial, String cicSub, String cigSub,
                                          String ciaSub, String civSub, boolean hasAi) {
        if (isTrial) return List.of("TRIAL_BASE");
        List<String> plans = new ArrayList<>(Arrays.asList(
            "BETA_CI_49305_USER_FLOWS",
            "ISV_BETA_CI-108233", "ISV_BETA_CI-49771", "ISV_BETA_CI-49772",
            "ISV_BETA_VDEV-86351",
            "ISV_PAID_SUBSCRIPTION", "ISV_PAID_SUBSCRIPTION_BASE",
            "NOTIFICATION_UNLIMITED"
        ));
        if ("subscribed".equals(cicSub)) plans.add("CIC_ENTERPRISE");
        if ("subscribed".equals(cigSub)) plans.add("CIG_PAID_SUBSCRIPTION");
        if (!"none".equals(ciaSub))      plans.add("CIA_PAID_SUBSCRIPTION");
        if ("subscribed".equals(civSub)) plans.add("CIV_PAID_SUBSCRIPTION");
        if (hasAi)                       plans.add("AI_PAID_SUBSCRIPTION");
        return Collections.unmodifiableList(plans);
    }

    // ── Build extendedData ────────────────────────────────────────────────
    static List<Document> buildExtendedData(int i, boolean isFedRamp, boolean hasVanity,
                                             String hostname, String cicSub, String cigSub,
                                             String ciaSub, String civSub,
                                             long subStart, boolean hasAi, long aiStart,
                                             long now, Random rng) {
        String n = String.format("%04d", i);
        List<Document> ed = new ArrayList<>();

        ed.add(kv("tenant_preferred_lang", pickLang(i)));
        ed.add(kv("isv.subscriptionStart", String.valueOf(subStart)));
        ed.add(kv("cic.subscriptionStart", String.valueOf(subStart)));
        ed.add(kv("cic.subscriptionEnd",   "0"));
        ed.add(kv("cia.subscriptionStart", String.valueOf(subStart)));
        ed.add(kv("cia.subscriptionEnd",   "0"));
        ed.add(kv("cig.subscriptionStart", String.valueOf(subStart)));
        ed.add(kv("cig.subscriptionEnd",   "0"));
        ed.add(kv("civ.subscriptionStart", String.valueOf(subStart)));
        ed.add(kv("civ.subscriptionEnd",   "0"));
        ed.add(kv("IS_FEDRAMP_TENANT",     isFedRamp ? "true" : "false"));
        ed.add(kv("tms_ibmiui",            fakeTmsIbmUi(i)));
        ed.add(kv("tms_ibmid_username",    fakeIbmIdToken(i)));
        ed.add(kv("login_url",
            "https://" + hostname + ".dev.verify.ibmcloudsecurity.com/ui/admin"));
        ed.add(kv("apisec_entitlements_grpadmin",
            "{\"entitlements\":[\"tenantadmin\"],\"identifier\":\"" + fakeGroupId(i, 1) + "\",\"type\":\"group\"}"));
        ed.add(kv("apisec_entitlements_grpappowner",
            "{\"entitlements\":[\"reserved_appowner\"],\"identifier\":\"" + fakeGroupId(i, 2) + "\",\"type\":\"group\"}"));
        ed.add(kv("partitionId",           String.valueOf(i % 50)));
        ed.add(kv("tms_initial_provisioning_agent_waves", INITIAL_WAVES));
        ed.add(kv("rmPartitionId",         String.valueOf(i % 20)));
        if (hasVanity) {
            ed.add(kv("vanity_hostnames", "custom-" + n + ".example.com"));
        }
        ed.add(kv("isv.subscriptionEnd",   "0"));
        if (hasAi) {
            ed.add(kv("ai.subscriptionEnd",   "0"));
            ed.add(kv("ai.subscriptionStart", String.valueOf(aiStart)));
        }
        ed.add(kv("isv.userCount",   String.valueOf((i % 5) * 100)));
        ed.add(kv("cic.userCount",   String.valueOf((i % 3) * 50)));
        ed.add(kv("apiVersion",      "v1.0"));
        ed.add(kv("operationType",   "0"));
        ed.add(kv("wait",            "false"));
        ed.add(kv("tms_operations_user", "<testcase_user>"));
        ed.add(kv("tms_last_provisioning_agent_waves", LAST_WAVES));

        return ed;
    }

    // ── Build planAttributes ──────────────────────────────────────────────
    static List<Document> buildPlanAttributes(boolean isTrial, boolean hasMfa,
                                               int isvUnits, String cicSub, String cigSub,
                                               String ciaSub, String civSub, boolean hasAi, int i) {
        String customerType = isTrial ? "Trial" : "Paid";
        List<Document> pa = new ArrayList<>();

        // CIG rate limits
        pa.add(kv("cig.inprocess.recon.rate.limit",     "4"));
        pa.add(kv("cig.sd.recon.rate.limit",            "48"));
        pa.add(kv("cig.regular.recon.rate.limit",       "32"));
        pa.add(kv("cia.source.ci",                      "false"));
        pa.add(kv("cia.duration",                       "0"));
        pa.add(kv("max.dynamicgroup.count",             "100"));
        pa.add(kv("cig.recon.scheduler.tenant.limit",   "50"));
        pa.add(kv("cig.provisioning.priority",          "0"));
        pa.add(kv("isv.beta.CI-49305",                  "true"));
        pa.add(kv("cig.recon.scheduler.appplication.limit", "5"));
        pa.add(kv("isv.identity.feed.connectedMode.maxUsersToFetch", "100000"));
        pa.add(kv("civ.duration",                       "0"));
        pa.add(kv("cig.provisioning",                   "true"));
        pa.add(kv("cic.appcatalog",                     "true"));
        pa.add(kv("tcp.limit",                          "400"));
        pa.add(kv("notification.sms.limit",             "-1"));
        pa.add(kv("cig.delta.scheduled.job.interval",   "30"));
        pa.add(kv("cig.user.count",                     "0"));
        pa.add(kv("cia.subscription",                   ciaSub));
        pa.add(kv("cic.subscription",                   cicSub));
        pa.add(kv("cig.subscription",                   cigSub));
        pa.add(kv("isv.beta.VDEV-86351",                "true"));
        pa.add(kv("max.user.count",                     "0"));
        pa.add(kv("isv.duration",                       "0"));
        pa.add(kv("isv.app.limit",                      "0"));
        pa.add(kv("cig.duration",                       "0"));
        pa.add(kv("isv.subscription",                   "subscribed"));
        pa.add(kv("cig.identity.feed.connectedMode.maxUsersToFetch", "100000"));
        pa.add(kv("license.lifetime",                   "0"));
        pa.add(kv("cia.source.ciabridge",               "true"));
        pa.add(kv("cic.app.limit",                      "0"));
        pa.add(kv("cig.provisioning.maxRetryCount",     "5"));
        pa.add(kv("notification.email.limit",           "-1"));
        pa.add(kv("cig.lifecycle.management",           "true"));
        pa.add(kv("cig.full.recon.rate.limit",          "16"));
        pa.add(kv("civ.apiaccess",                      "true"));
        pa.add(kv("cig.app.limit",                      "0"));
        if (hasAi) pa.add(kv("ai.duration",             "0"));
        pa.add(kv("notification.push.limit",            "-1"));
        pa.add(kv("cic.duration",                       "0"));
        pa.add(kv("isv.beta.CI-108233",                 "true"));
        pa.add(kv("fsso",                               "true"));
        pa.add(kv("cig.user.self.care",                 "true"));
        pa.add(kv("notification.customization.sender",  "true"));
        if (hasAi) pa.add(kv("ai.subscription",        "subscribed"));
        pa.add(kv("civ.app.limit",                      "0"));
        pa.add(kv("app.limit",                          "0"));
        pa.add(kv("cic.download.isam",                  "true"));
        pa.add(kv("mfa.authn",                          hasMfa ? "true" : "false"));
        pa.add(kv("isv.beta.CI-49772",                  "true"));
        pa.add(kv("isv.beta.CI-49771",                  "true"));
        pa.add(kv("datapower.requestRateTier",          "Normal"));
        pa.add(kv("civ.subscription",                   civSub));
        pa.add(kv("user.count",                         "0"));
        pa.add(kv("notification.voice.limit",           "-1"));
        pa.add(kv("isv.resource.units",                 String.valueOf(isvUnits)));
        pa.add(kv("customer.type",                      customerType));
        pa.add(kv("cic.eligible.participants",          "0"));
        pa.add(kv("isv.userCount",                      String.valueOf((i % 5) * 100)));
        pa.add(kv("civ.eligible.participants",          "0"));
        pa.add(kv("civ.employees",                      "0"));

        return pa;
    }

    // ── Build partNumbers ─────────────────────────────────────────────────
    static List<Document> buildPartNumbers(boolean isTrial, long subStart) {
        if (isTrial) return Collections.emptyList();
        return List.of(
            new Document("partnumber",          "D0231ZX")
                .append("description",          "IBM Security Verify Resource Units Annual Subscription")
                .append("announced",            "2020-06-01")
                .append("quantity",             1500)
                .append("contractStartDate",    0L)
                .append("contractEndDate",       0L)
                .append("plans",                List.of("ISV_PAID_SUBSCRIPTION_BASE", "NOTIFICATION_UNLIMITED"))
                .append("version",              "1.0")
                .append("createdDateTime",      subStart)
                .append("lastUpdatedDateTime",  0L)
        );
    }

    // ── Language pool ─────────────────────────────────────────────────────
    static final String[] LANGS = {"EN", "EN", "EN", "EN", "EN", "EN", "FR", "DE", "JA", "ES"};
    static String pickLang(int i) { return LANGS[i % LANGS.length]; }

    // ── Company pool (500 fake company names — no real PII) ───────────────
    static String pickCompany(int i) {
        String[] SUFFIXES = {"Inc", "LLC", "Corp", "Ltd", "GmbH", "S.A.", "Co", "AG"};
        String[] PREFIXES = {
            "Apex", "Blue", "Core", "Delta", "Echo", "Forge", "Hex", "Ion",
            "Jade", "Kova", "Lumen", "Mira", "Nova", "Onyx", "Prism", "Quark",
            "Ridge", "Solar", "Terra", "Umbra", "Vanta", "Wren", "Xeno", "York", "Zeta"
        };
        return PREFIXES[i % PREFIXES.length] + " " + SUFFIXES[(i / PREFIXES.length) % SUFFIXES.length];
    }

    // ── Helpers ───────────────────────────────────────────────────────────
    static Document kv(String key, String value) {
        return new Document("key", key).append("value", value);
    }

    // ═════════════════════════════════════════════════════════════════════
    public static void main(String[] args) {
        if (URI == null) { System.err.println("Set MONGODB_URI"); System.exit(1); }

        try (MongoClient client = MongoClients.create(URI)) {
            MongoDatabase             db         = client.getDatabase("verify-demo");
            MongoCollection<Document> tenants    = db.getCollection("tenants");
            MongoCollection<Document> tasks      = db.getCollection("tasks");
            MongoCollection<Document> ops        = db.getCollection("operations");
            MongoCollection<Document> heartbeats = db.getCollection("agentHeartbeats");

            // ── Drop collections ──────────────────────────────────────────
            System.out.print("Dropping collections... ");
            tenants.drop(); tasks.drop(); ops.drop(); heartbeats.drop();
            System.out.println("done.");

            // ── Indexes ───────────────────────────────────────────────────
            System.out.print("Creating indexes... ");

            tenants.createIndex(Indexes.ascending("hostname"),
                new IndexOptions().unique(true));
            tenants.createIndex(Indexes.ascending("id"),
                new IndexOptions().unique(true));
            tenants.createIndex(Indexes.ascending("tenantPlans"));
            tenants.createIndex(Indexes.ascending("geography", "status"));
            tenants.createIndex(Indexes.ascending("extendedData.key", "extendedData.value"));
            tenants.createIndex(Indexes.ascending("planAttributes.key", "planAttributes.value"));
            tenants.createIndex(Indexes.ascending("planAttributeOverrides.key", "planAttributeOverrides.value"));
            tasks.createIndex(Indexes.ascending("operationId", "wave", "statusCode"));
            heartbeats.createIndex(Indexes.ascending("expiresAt"),
                new IndexOptions().expireAfter(0L, TimeUnit.SECONDS));

            System.out.println("done.");

            // ── Seed tenants ──────────────────────────────────────────────
            System.out.printf("Seeding %,d tenants in batches of %d...%n", NUM_TENANTS, BATCH_SIZE);

            long   now          = System.currentTimeMillis();
            String demoTenantId = UUID.randomUUID().toString();
            Random rng          = new Random(42); // fixed seed for reproducibility

            int fedRampCount = 0, mfaCount = 0, vanityCount = 0, aiCount = 0;
            List<Document> batch = new ArrayList<>(BATCH_SIZE);

            for (int i = 0; i < NUM_TENANTS; i++) {
                String  n         = String.format("%04d", i);
                boolean isTrial   = (i % 11 == 10);
                boolean isFedRamp = rng.nextDouble() < 0.03;
                boolean hasMfa    = rng.nextDouble() < 0.70;
                boolean hasVanity = rng.nextDouble() < 0.15;
                boolean hasAi     = !isTrial && rng.nextDouble() < 0.40;
                String  geo       = pickGeo(i);
                String  region    = pickRegion(geo, rng);
                String  status    = STATUS_POOL[i % STATUS_POOL.length];

                // Subscription variants
                String cicSub  = pickSub(i, 1);
                String cigSub  = pickSub(i, 2);
                String ciaSub  = pickSub(i, 3);   // more likely "none"
                String civSub  = pickSub(i, 0);
                int    isvUnits = isTrial ? 0 : (100 + (i % 50) * 20);   // e.g. 100–1080

                // Timestamps
                long createdAt = now - (long)(rng.nextInt(730)) * 86400000L;
                long subStart  = createdAt + 3600_000L;               // sub starts 1h after creation
                long aiStart   = hasAi ? subStart + (long) rng.nextInt(90) * 86400000L : 0L;
                long lastUpdated = now - (long) rng.nextInt(30) * 86400000L;

                if (isFedRamp) fedRampCount++;
                if (hasMfa)    mfaCount++;
                if (hasVanity) vanityCount++;
                if (hasAi)     aiCount++;

                String hostname = "tenant-" + n;

                Document doc = new Document()
                    .append("hostname",                    hostname)
                    .append("primaryURL",                  hostname + ".dev.verify.ibmcloudsecurity.com")
                    .append("contact",                     new Document("id", fakeEnc1("contact-" + i)))
                    .append("company",                     pickCompany(i))
                    .append("geography",                   geo)
                    .append("region",                      region)
                    .append("registryPasswordHash",        "Default")
                    .append("trialExpiration",             isTrial ? now + 30L * 86400000 : 0L)
                    .append("purchasedUserCount",          isTrial ? 0 : 0)
                    .append("verifyEmployeeCount",         0)
                    .append("verifyEligibleParticipants",  0)
                    .append("connectEligibleParticipants", 0)
                    .append("planAttributeOverrides",
                        buildPlanAttributeOverrides(isTrial, isvUnits, cicSub, cigSub, ciaSub, civSub))
                    .append("tenantPlans",
                        buildTenantPlans(isTrial, cicSub, cigSub, ciaSub, civSub, hasAi))
                    .append("extendedData",
                        buildExtendedData(i, isFedRamp, hasVanity, hostname, cicSub, cigSub,
                                          ciaSub, civSub, subStart, hasAi, aiStart, now, rng))
                    .append("planAttributes",
                        buildPlanAttributes(isTrial, hasMfa, isvUnits, cicSub, cigSub,
                                            ciaSub, civSub, hasAi, i))
                    .append("partNumbers",
                        buildPartNumbers(isTrial, subStart))
                    .append("attributeLock",               new Document())
                    .append("status",                      status)
                    .append("is_active",                   "active".equals(status))
                    .append("version",                     "2.99")
                    .append("createdDateTime",             createdAt)
                    .append("lastUpdatedDateTime",         lastUpdated)
                    .append("id",                          i == 0 ? demoTenantId : UUID.randomUUID().toString());

                
                batch.add(doc);

                if (batch.size() == BATCH_SIZE || i == NUM_TENANTS - 1) {
                    tenants.insertMany(batch, new InsertManyOptions().ordered(false));
                    System.out.printf("  inserted %,d / %,d%n", Math.min((i + 1), NUM_TENANTS), NUM_TENANTS);
                    batch.clear();
                }
            }

            System.out.printf("%nSeeded %,d tenants:%n", NUM_TENANTS);
            System.out.printf("  FedRAMP (IS_FEDRAMP_TENANT=true)  : %d  (%.1f%%)  target ~3%%%n",
                fedRampCount,  fedRampCount  * 100.0 / NUM_TENANTS);
            System.out.printf("  MFA     (mfa.authn=true)          : %d  (%.1f%%)  target ~70%%%n",
                mfaCount,      mfaCount      * 100.0 / NUM_TENANTS);
            System.out.printf("  Vanity  (vanity_hostnames key)    : %d  (%.1f%%)  target ~15%%%n",
                vanityCount,   vanityCount   * 100.0 / NUM_TENANTS);
            System.out.printf("  AI      (ai.subscription=subscribed): %d  (%.1f%%)  target ~40%%%n",
                aiCount,       aiCount       * 100.0 / NUM_TENANTS);

            // ── Seed operation ────────────────────────────────────────────
            ops.insertOne(new Document("_id", OP_ID)
                .append("tenantId",        demoTenantId)
                .append("currentWave",     1)
                .append("totalWaves",      4)
                .append("waveAgentCounts", List.of(9, 7, 2, 4))
                .append("completedAgents", new ArrayList<>())
                .append("waveState",       "in_progress")
                .append("updatedAt",       new Date())
            );

            // ── Seed wave-1 tasks ─────────────────────────────────────────
            List<String> wave1Agents = List.of("CLOUDTA", "DPCM", "ENVOPS");
            long taskNow = System.currentTimeMillis();
            tasks.insertMany(
                wave1Agents.stream().map(agent -> new Document()
                    .append("operationId",     OP_ID)
                    .append("operation",       "create")
                    .append("wave",            1)
                    .append("owner",           agent)
                    .append("statusCode",      0)
                    .append("message",         null)
                    .append("failedOperation", null)
                    .append("failingAgent",    null)
                    .append("taskCreateTime",  taskNow)
                    .append("agentStartTime",  0L)
                    .append("agentEndTime",    0L)
                ).collect(Collectors.toList()),
                new InsertManyOptions().ordered(false)
            );

            // ── Seed agentHeartbeats (wave 1) ─────────────────────────────
            Date heartbeatExpiry = new Date(taskNow + 60_000);
            heartbeats.insertMany(
                wave1Agents.stream().map(agent -> new Document()
                    .append("_id",           OP_ID + ":" + agent)
                    .append("operationId",   OP_ID)
                    .append("agentId",       agent)
                    .append("wave",          1)
                    .append("lastRenewedAt", new Date())
                    .append("expiresAt",     heartbeatExpiry)
                ).collect(Collectors.toList()),
                new InsertManyOptions().ordered(false)
            );

            System.out.println("\nSeeded:");
            System.out.println("  operations      — op-demo-001  (currentWave:1, totalWaves:4, waveState:in_progress)");
            System.out.println("  tasks           — CLOUDTA / DPCM / ENVOPS  (wave 1, statusCode 0)");
            System.out.println("  agentHeartbeats — CLOUDTA / DPCM / ENVOPS  (wave 1, 60s TTL)");
            System.out.println("\nDone. Ready for WatchWaves and WatchHierarchy.");
        }
    }
}
