// ============================================================================
// Seed inicial do MongoDB para o Gateway de Controle de TPS
// Executado automaticamente na primeira inicializacao do container MongoDB.
// ============================================================================

const dbName = "gateway_db";
const gatewayDb = db.getSiblingDB(dbName);

// Cria role customizada: readWrite em gateway_configs, append-only (find + insert) em gateway_config_history
const appUser = process.env.MONGO_APP_USER || "gateway_app";
const appPassword = process.env.MONGO_APP_PASSWORD;
if (appPassword) {
  try {
    gatewayDb.createRole({
      role: "gatewayConfigWriter",
      privileges: [
        { resource: { db: dbName, collection: "gateway_configs" }, actions: ["find", "insert", "update"] },
        { resource: { db: dbName, collection: "gateway_config_history" }, actions: ["find", "insert"] }
      ],
      roles: []
    });
  } catch (err) {
    print(`[mongo-init] Role 'gatewayConfigWriter' ja existe: ${err.message}`);
  }
  try {
    gatewayDb.createUser({
      user: appUser,
      pwd: appPassword,
      roles: [{ role: "gatewayConfigWriter", db: dbName }]
    });
    print(`[mongo-init] Usuario de aplicacao '${appUser}' criado com menor privilegio em ${dbName}.`);
  } catch (err) {
    print(`[mongo-init] Usuario '${appUser}' ja existe ou nao pode ser criado: ${err.message}`);
  }
}

const initialConfig = {
  _id: "active_config",
  configVersion: 1,
  previousConfigVersion: null,
  updatedBy: "seed-init",
  updatedAt: new Date().toISOString(),
  globalMaxTps: 25,
  safetyMarginTps: 0,
  lanes: [
    {
      id: "payments",
      baseTps: 8,
      priority: 1,
      enabled: true,
      enforcementMode: "enforce",
      upstreamId: "default",
      allowedClientIds: ["svc-payments-client"],
      routes: [
        { method: "POST", pathPrefix: "/api/v1/payments" },
        { method: "GET", pathPrefix: "/api/v1/payments" }
      ]
    },
    {
      id: "orders",
      baseTps: 6,
      priority: 2,
      enabled: true,
      enforcementMode: "enforce",
      upstreamId: "default",
      allowedClientIds: ["svc-orders-client", "svc-payments-client"],
      routes: [
        { method: "*", pathPrefix: "/api/v1/orders" }
      ]
    },
    {
      id: "customers",
      baseTps: 5,
      priority: 3,
      enabled: true,
      enforcementMode: "enforce",
      upstreamId: "default",
      allowedClientIds: [],
      routes: [
        { method: "GET", pathPrefix: "/api/v1/customers" },
        { method: "PUT", pathPrefix: "/api/v1/customers" }
      ]
    },
    {
      id: "notifications",
      baseTps: 4,
      priority: 4,
      enabled: true,
      enforcementMode: "enforce",
      upstreamId: "default",
      allowedClientIds: [],
      routes: [
        { method: "POST", pathPrefix: "/api/v1/notifications" }
      ]
    },
    {
      id: "default",
      baseTps: 2,
      priority: 999,
      enabled: true,
      enforcementMode: "enforce",
      upstreamId: "default",
      allowedClientIds: [],
      routes: []
    }
  ]
};

gatewayDb.gateway_configs.replaceOne(
  { _id: "active_config" },
  initialConfig,
  { upsert: true }
);

const { _id, ...historySeed } = initialConfig;
gatewayDb.gateway_config_history.updateOne(
  { configVersion: 1 },
  { $setOnInsert: { ...historySeed, archivedAt: new Date().toISOString() } },
  { upsert: true }
);

print("[mongo-init] Configuracao inicial v1 aplicada com sucesso em gateway_db.gateway_configs.");
