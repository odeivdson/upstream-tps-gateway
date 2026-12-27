-- ============================================================================
-- Script Lua Atomico de Controle de TPS, Fair-Share e Emprestimo Dinamico
-- ============================================================================
-- KEYS[1]: chave da janela global (ex.: "gw:{default}:win:global" ou "gw:{partner-b}:win:global")
-- KEYS[2]: chave da janela da lane atual (ex.: "gw:{default}:win:lane:payments")
-- KEYS[3]: ZSET de demanda ativa por prioridade (ex.: "gw:{default}:demand:priorities")
-- KEYS[4]: (opcional) chave de sub-cota por cliente (ex.: "gw:{default}:win:lane:orders:client:svc-a")
--
-- ARGV[1]: effectiveGlobalMaxTps (inteiro >= 1; ex.: 25 - safetyMargin - aimd)
-- ARGV[2]: laneId (string)
-- ARGV[3]: baseTps (inteiro >= 0)
-- ARGV[4]: priority (inteiro >= 1; menor numero = maior prioridade)
-- ARGV[5]: enabled ("1" ou "0")
-- ARGV[6]: headroomTps (inteiro >= 0; folga reservada quando ha prioridade maior ativa)
-- ARGV[7]: uniqueSeq (sufixo unico para evitar colisao de membro no ZSET)
-- ARGV[8]: isShadow ("1" = avalia sem consumir cota global nem poluir demanda; "0" = enforce)
-- ARGV[9]: (opcional) maxTpsPerClient (inteiro >= 0; 0 = desabilitado)
--
-- Codigos inteiros de decisao (zero alocacao de string no caller):
--   1 = ALLOWED_OWN
--   2 = ALLOWED_BORROWED
--   3 = DENIED_GLOBAL_LIMIT
--   4 = DENIED_LANE_DISABLED
--   5 = DENIED_CLIENT_QUOTA
--
-- Retorno: { allowed (0|1), decisionCode (int), remainingGlobal (int), retryAfterSeconds (int), retryAfterMs (int) }
-- ============================================================================

-- 1. Kill-switch operacional: bloqueia imediatamente se a lane estiver desabilitada
if ARGV[5] == "0" then
    return { 0, 4, 0, 1, 1000 }
end

local globalMax = tonumber(ARGV[1])
local laneId = ARGV[2]
local baseTps = tonumber(ARGV[3])
local priority = tonumber(ARGV[4])
local headroom = tonumber(ARGV[6])
local seq = ARGV[7]
local isShadow = (ARGV[8] == "1")
local maxPerClient = tonumber(ARGV[9]) or 0
local hasClientLimit = (maxPerClient > 0 and #KEYS >= 4)

-- 2. Relogio autoritativo do servidor Redis em milissegundos (evita clock skew entre replicas)
local t = redis.call("TIME")
local nowMs = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
local windowStart = nowMs - 1000

-- 3. Limpeza da janela deslizante de 1.000 ms (global, lane, demanda e cliente opcional)
redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", windowStart)
redis.call("ZREMRANGEBYSCORE", KEYS[2], "-inf", windowStart)
redis.call("ZREMRANGEBYSCORE", KEYS[3], "-inf", windowStart)

local globalCount = redis.call("ZCARD", KEYS[1])
local laneCount = redis.call("ZCARD", KEYS[2])

-- 3b. Sub-cota fair-share por clientId (azp) antes de consumir slot global ou sinalizar demanda
if hasClientLimit then
    redis.call("ZREMRANGEBYSCORE", KEYS[4], "-inf", windowStart)
    local clientCount = redis.call("ZCARD", KEYS[4])
    if clientCount >= maxPerClient then
        local oldestClient = redis.call("ZRANGE", KEYS[4], 0, 0, "WITHSCORES")
        local retryMs = 1000
        if #oldestClient >= 2 then
            local waitMs = (tonumber(oldestClient[2]) + 1000) - nowMs
            if waitMs > 0 then
                retryMs = waitMs
            end
        end
        local retrySec = math.max(1, math.ceil(retryMs / 1000))
        return { 0, 5, math.max(0, globalMax - globalCount), retrySec, retryMs }
    end
end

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
    return { 0, 3, 0, retrySec, retryMs }
end

local member = tostring(nowMs) .. ":" .. laneId .. ":" .. seq

-- 5. Cota propria: lane ainda abaixo do seu baseTps garantido
if laneCount < baseTps then
    if not isShadow then
        redis.call("ZADD", KEYS[1], nowMs, member)
        redis.call("ZADD", KEYS[2], nowMs, member)
        redis.call("EXPIRE", KEYS[1], 3)
        redis.call("EXPIRE", KEYS[2], 3)
        if hasClientLimit then
            redis.call("ZADD", KEYS[4], nowMs, member)
            redis.call("EXPIRE", KEYS[4], 3)
        end
    end
    local remaining = math.max(0, globalMax - (globalCount + (isShadow and 0 or 1)))
    return { 1, 1, remaining, 0, 0 }
end

-- 6. Emprestimo de capacidade ociosa (ate 100% da folga, respeitando headroom se houver prioridade maior ativa)
local activePrios = redis.call("ZRANGE", KEYS[3], 0, -1)
local higherPrioActive = false
for i = 1, #activePrios do
    if tonumber(activePrios[i]) < priority then
        higherPrioActive = true
        break
    end
end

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
    return { 0, 3, math.max(0, globalMax - globalCount), retrySec, retryMs }
end

-- Emprestimo concedido (desempate FIFO pela ordem atomica de execucao do script Lua)
if not isShadow then
    redis.call("ZADD", KEYS[1], nowMs, member)
    redis.call("ZADD", KEYS[2], nowMs, member)
    redis.call("EXPIRE", KEYS[1], 3)
    redis.call("EXPIRE", KEYS[2], 3)
    if hasClientLimit then
        redis.call("ZADD", KEYS[4], nowMs, member)
        redis.call("EXPIRE", KEYS[4], 3)
    end
end
local remainingAfterBorrow = math.max(0, globalMax - (globalCount + (isShadow and 0 or 1)))
return { 1, 2, remainingAfterBorrow, 0, 0 }
