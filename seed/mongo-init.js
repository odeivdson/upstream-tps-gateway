// ============================================================================
// Seed inicial do MongoDB para o Gateway de Controle de TPS
// Executado automaticamente na primeira inicializacao do container MongoDB.
// ============================================================================

const dbName = "gateway_db";
const gatewayDb = db.getSiblingDB(dbName);

// Documento unico versionado: fonte de verdade lida em polling pelo Gateway.
// Alteracoes feitas pelo PM aqui convergem em segundos via troca atomica de snapshot.
const initialConfig = {
  // Identificador fixo do documento ativo (leitura O(1) sem Replica Set)
  _id: "active_config",

  // Versao monotona incrementada a cada alteracao do PM (usada para auditoria e rollback)
  configVersion: 1,

  // Versao anterior para rastreabilidade de rollback
  previousConfigVersion: null,

  // Usuario/sistema responsavel pela ultima alteracao
  updatedBy: "seed-init",

  // Timestamp ISO UTC da ultima alteracao
  updatedAt: new Date().toISOString(),

  // Teto global estrito compartilhado entre todas as lanes (padrao do fornecedor: 25 TPS)
  globalMaxTps: 25,

  // Margem de seguranca opcional (padrao 0 = permite atingir 25 TPS exatos; >0 em prod para jitter)
  safetyMarginTps: 0,

  // Lista de lanes (servicos) configuradas dinamicamente + lane "default" obrigatoria.
  // Regra de ouro: sum(lanes[].baseTps) <= globalMaxTps
  // Prioridade: menor valor numerico = maior prioridade (P1 > P2 > ... > default)
  lanes: [
    {
      // Identificador unico da lane
      id: "payments",
      // Cota garantida (base) em TPS quando houver demanda
      baseTps: 8,
      // Prioridade mais alta (menor numero)
      priority: 1,
      // Kill-switch operacional: false retorna 503 imediatamente sem encaminhar ao upstream
      enabled: true,
      // "enforce" aplica bloqueio 429; "shadow" apenas calcula e marca X-Gateway-Decision: would_rate_limit
      enforcementMode: "enforce",
      // Lista opcional de client_ids (azp) autorizados; vazio/nulo permite qualquer cliente autenticado
      allowedClientIds: ["svc-payments-client"],
      // Regras de roteamento: metodo especifico ("POST", "GET") tem precedencia sobre "*"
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
      allowedClientIds: [],
      routes: [
        { method: "POST", pathPrefix: "/api/v1/notifications" }
      ]
    },
    {
      // Lane obrigatoria para requisicoes que nao casarem com nenhuma rota parametrizada.
      // Deve possuir sempre a menor prioridade (maior valor numerico) do sistema.
      id: "default",
      baseTps: 2,
      priority: 999,
      enabled: true,
      enforcementMode: "enforce",
      allowedClientIds: [],
      routes: []
    }
  ]
};

// Upsert idempotente da configuracao ativa
gatewayDb.gateway_configs.replaceOne(
  { _id: "active_config" },
  initialConfig,
  { upsert: true }
);

// Registro inicial no historico de configuracoes para auditoria e rollback rapido
gatewayDb.gateway_config_history.updateOne(
  { configVersion: 1 },
  { $setOnInsert: { ...initialConfig, archivedAt: new Date().toISOString() } },
  { upsert: true }
);

print("[mongo-init] Configuracao inicial v1 aplicada com sucesso em gateway_db.gateway_configs.");
