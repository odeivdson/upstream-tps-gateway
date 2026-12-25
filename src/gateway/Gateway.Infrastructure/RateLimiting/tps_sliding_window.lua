-- ============================================================================
-- Script Lua Atomico de Controle de TPS e Emprestimo Dinamico (Redis EVALSHA)
-- ============================================================================
-- KEYS[1]: chave da janela global (ex.: "gw:win:global")
-- KEYS[2]: chave da janela da lane atual (ex.: "gw:win:lane:payments")
-- KEYS[3]: ZSET de demanda ativa por prioridade (ex.: "gw:demand:priorities")
--
-- ARGV[1]: effectiveGlobalMaxTps (inteiro >= 1; ex.: 25 - safetyMargin - aimd)
-- ARGV[2]: laneId (string)
-- ARGV[3]: baseTps (inteiro >= 0)
-- ARGV[4]: priority (inteiro >= 1; menor numero = maior prioridade)
-- ARGV[5]: enabled ("1" ou "0")
-- ARGV[6]: headroomTps (inteiro >= 0; folga reservada quando ha prioridade maior ativa)
-- ARGV[7]: uniqueSeq (sufixo unico para evitar colisao de membro no ZSET)
-- ARGV[8]: isShadow ("1" = avalia sem consumir cota global nem poluir demanda; "0" = enforce)
--
-- Retorno: { allowed (0|1), decisionCode (string), remainingGlobal (int), retryAfterSeconds (int), retryAfterMs (int) }
-- ============================================================================

-- 1. Kill-switch operacional: bloqueia imediatamente se a lane estiver desabilitada
if ARGV[5] == "0" then
    return { 0, "DENIED_LANE_DISABLED", 0, 1, 1000 }
end

local globalMax = tonumber(ARGV[1])
local laneId = ARGV[2]
local baseTps = tonumber(ARGV[3])
local priority = tonumber(ARGV[4])
local headroom = tonumber(ARGV[6])
local seq = ARGV[7]
local isShadow = (ARGV[8] == "1")

-- 2. Relogio autoritativo do servidor Redis em milissegundos (evita clock skew entre replicas)
local t = redis.call("TIME")
local nowMs = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
local windowStart = nowMs - 1000

-- 3. Limpeza da janela deslizante de 1.000 ms (global, lane e demanda de prioridades)
redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", windowStart)
redis.call("ZREMRANGEBYSCORE", KEYS[2], "-inf", windowStart)
redis.call("ZREMRANGEBYSCORE", KEYS[3], "-inf", windowStart)

local globalCount = redis.call("ZCARD", KEYS[1])
local laneCount = redis.call("ZCARD", KEYS[2])

-- Registra demanda ativa apenas para lanes Enforce (inclusive se barradas no teto global,
-- garantindo que P1 sinalize demanda mesmo sob flood de P3/default).
if not isShadow then
    redis.call("ZADD", KEYS[3], nowMs, tostring(priority))
    redis.call("EXPIRE", KEYS[3], 3)
end

-- 4. Teto global absoluto
if globalCount >= globalMax then
    local oldest = redis.call("ZRANGE", KEYS[1], 0, 0, "WITHSCORES")
    local retryMs = 1000
    local retrySec = 1
    if #oldest >= 2 then
        local oldestMs = tonumber(oldest[2])
        local waitMs = (oldestMs + 1000) - nowMs
        if waitMs > 0 then
            retryMs = waitMs
            retrySec = math.max(1, math.ceil(waitMs / 1000))
        end
    end
    return { 0, "DENIED_GLOBAL_LIMIT", 0, retrySec, retryMs }
end

local member = tostring(nowMs) .. ":" .. laneId .. ":" .. seq

-- 5. Cota propria: lane ainda abaixo do seu baseTps garantido
if laneCount < baseTps then
    if not isShadow then
        redis.call("ZADD", KEYS[1], nowMs, member)
        redis.call("ZADD", KEYS[2], nowMs, member)
        redis.call("EXPIRE", KEYS[1], 3)
        redis.call("EXPIRE", KEYS[2], 3)
    end
    local remaining = math.max(0, globalMax - (globalCount + (isShadow and 0 or 1)))
    return { 1, "ALLOWED_OWN", remaining, 0, 0 }
end

-- 6. Emprestimo de capacidade ociosa (ate 100% da folga, respeitando headroom se houver prioridade maior ativa)
-- Verifica se existe alguma prioridade estritamente maior (numero menor) ativa na janela atual
local activePrios = redis.call("ZRANGE", KEYS[3], 0, -1)
local higherPrioActive = false
for i = 1, #activePrios do
    if tonumber(activePrios[i]) < priority then
        higherPrioActive = true
        break
    end
end

-- Se ha prioridade maior ativa e restam apenas slots de headroom, preserva para a prioridade maior
if higherPrioActive and headroom > 0 and globalCount >= (globalMax - headroom) then
    local oldest = redis.call("ZRANGE", KEYS[1], 0, 0, "WITHSCORES")
    local retryMs = 250
    if #oldest >= 2 then
        local waitMs = (tonumber(oldest[2]) + 1000) - nowMs
        if waitMs > 0 then
            retryMs = waitMs
        end
    end
    local retrySec = math.max(1, math.ceil(retryMs / 1000))
    return { 0, "DENIED_GLOBAL_LIMIT", math.max(0, globalMax - globalCount), retrySec, retryMs }
end

-- Emprestimo concedido (desempate FIFO pela ordem atomica de execucao do script Lua)
-- Devolucao automatica ocorre naturalmente quando estes slots expirarem em 1.000 ms
if not isShadow then
    redis.call("ZADD", KEYS[1], nowMs, member)
    redis.call("ZADD", KEYS[2], nowMs, member)
    redis.call("EXPIRE", KEYS[1], 3)
    redis.call("EXPIRE", KEYS[2], 3)
end
local remainingAfterBorrow = math.max(0, globalMax - (globalCount + (isShadow and 0 or 1)))
return { 1, "ALLOWED_BORROWED", remainingAfterBorrow, 0, 0 }
