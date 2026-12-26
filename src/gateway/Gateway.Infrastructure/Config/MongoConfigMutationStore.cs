using System.Security.Cryptography;
using System.Text;
using Gateway.Application.Ports;
using Gateway.Domain.Validation;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Gateway.Infrastructure.Config;

/// <summary>
/// Implementacao MongoDB de mutacao segura da configuracao:
/// - Validacao sincrona via SnapshotValidator antes de qualquer escrita.
/// - Concorrencia otimista (CAS) por configVersion atual.
/// - Arquivamento automatico em gateway_config_history para auditoria e rollback em 1 clique.
/// - Reload imediato no MongoConfigSyncWorker local apos sucesso.
/// </summary>
public sealed class MongoConfigMutationStore : IConfigMutationStore
{
    private const string ActiveConfigId = "active_config";
    private const string HistoryCollectionName = "gateway_config_history";

    private readonly IMongoCollection<BsonDocument> _activeCollection;
    private readonly IMongoCollection<BsonDocument> _historyCollection;
    private readonly MongoConfigOptions _options;
    private readonly MongoConfigSyncWorker _syncWorker;
    private readonly ILogger<MongoConfigMutationStore> _logger;

    public MongoConfigMutationStore(
        IMongoClient mongoClient,
        MongoConfigOptions options,
        MongoConfigSyncWorker syncWorker,
        ILogger<MongoConfigMutationStore> logger)
    {
        var db = mongoClient.GetDatabase(options.DatabaseName);
        _activeCollection = db.GetCollection<BsonDocument>(options.CollectionName);
        _historyCollection = db.GetCollection<BsonDocument>(HistoryCollectionName);
        _options = options;
        _syncWorker = syncWorker;
        _logger = logger;
    }

    public async Task<ConfigMutationResult> UpdateConfigAsync(
        RawGatewayConfig rawConfig,
        long expectedPreviousVersion,
        string updatedBy,
        CancellationToken cancellationToken)
    {
        if (rawConfig.ConfigVersion <= expectedPreviousVersion)
        {
            return new ConfigMutationResult(
                false,
                400,
                "non_monotonic_version",
                $"configVersion ({rawConfig.ConfigVersion}) must be greater than expectedPreviousVersion ({expectedPreviousVersion}).");
        }

        var nowIso = DateTimeOffset.UtcNow.ToString("O");
        var normalizedRaw = rawConfig with
        {
            PreviousConfigVersion = expectedPreviousVersion,
            UpdatedBy = updatedBy,
            UpdatedAt = nowIso
        };

        var validation = SnapshotValidator.ValidateAndBuild(
            normalizedRaw,
            DateTimeOffset.UtcNow,
            _options.RequireHttpsUpstreams,
            _options.AllowedUpstreamHosts);
        if (!validation.IsValid || validation.Snapshot is null)
        {
            return new ConfigMutationResult(false, 400, "validation_failed", validation.ErrorMessage);
        }

        try
        {
            var doc = BuildBsonDocument(normalizedRaw, nowIso);
            var jsonHash = ComputeSha256(doc.ToJson());

            // CAS atomico no MongoDB: apenas substitui se a versao atual bater com expectedPreviousVersion
            var casFilter = Builders<BsonDocument>.Filter.And(
                Builders<BsonDocument>.Filter.Eq("_id", ActiveConfigId),
                Builders<BsonDocument>.Filter.Eq("configVersion", expectedPreviousVersion));

            var replaceResult = await _activeCollection.ReplaceOneAsync(casFilter, doc, cancellationToken: cancellationToken);
            if (replaceResult.MatchedCount == 0)
            {
                return new ConfigMutationResult(
                    false,
                    409,
                    "version_conflict",
                    $"Active configVersion does not match expectedPreviousVersion ({expectedPreviousVersion}).");
            }

            // Arquiva no historico para auditoria e rollback
            var historyDoc = doc.DeepClone().AsBsonDocument;
            historyDoc.Remove("_id");
            historyDoc["archivedAt"] = nowIso;
            historyDoc["configHash"] = jsonHash;
            await _historyCollection.InsertOneAsync(historyDoc, cancellationToken: cancellationToken);

            // Convergencia local imediata
            await _syncWorker.PollOnceAsync(cancellationToken);

            var published = _syncWorker.GetCurrentSnapshot() ?? validation.Snapshot;
            return new ConfigMutationResult(true, 200, null, null, published);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(ex, "Failed to update gateway configuration in MongoDB.");
            return new ConfigMutationResult(false, 503, "config_store_error", "Failed to persist configuration update.");
        }
    }

    public async Task<IReadOnlyList<ConfigHistoryEntry>> GetHistoryAsync(int limit, CancellationToken cancellationToken)
    {
        var boundedLimit = Math.Clamp(limit, 1, 100);
        var docs = await _historyCollection
            .Find(FilterDefinition<BsonDocument>.Empty)
            .Sort(Builders<BsonDocument>.Sort.Descending("configVersion"))
            .Limit(boundedLimit)
            .ToListAsync(cancellationToken);

        var result = new List<ConfigHistoryEntry>(docs.Count);
        foreach (var doc in docs)
        {
            var version = doc.TryGetValue("configVersion", out var v) && v.IsNumeric ? v.ToInt64() : 0;
            long? prev = doc.TryGetValue("previousConfigVersion", out var pv) && pv.IsNumeric ? pv.ToInt64() : null;
            var globalMax = doc.TryGetValue("globalMaxTps", out var gm) && gm.IsNumeric ? gm.ToInt32() : 0;
            var safety = doc.TryGetValue("safetyMarginTps", out var sm) && sm.IsNumeric ? sm.ToInt32() : 0;
            var updatedBy = doc.TryGetValue("updatedBy", out var ub) && ub.IsString ? ub.AsString : null;
            var updatedAt = doc.TryGetValue("updatedAt", out var ua) && ua.IsString ? ua.AsString : null;
            var archivedAt = doc.TryGetValue("archivedAt", out var aa) && aa.IsString ? aa.AsString : null;
            var laneCount = doc.TryGetValue("lanes", out var ln) && ln.IsBsonArray ? ln.AsBsonArray.Count : 0;

            result.Add(new ConfigHistoryEntry(version, prev, globalMax, safety, updatedBy, updatedAt, archivedAt, laneCount));
        }

        return result;
    }

    public async Task<ConfigMutationResult> RollbackToVersionAsync(
        long targetVersion,
        string updatedBy,
        CancellationToken cancellationToken)
    {
        if (targetVersion <= 0)
        {
            return new ConfigMutationResult(false, 400, "invalid_version", "targetVersion must be > 0.");
        }

        try
        {
            var historyFilter = Builders<BsonDocument>.Filter.Eq("configVersion", targetVersion);
            var historyDoc = await _historyCollection.Find(historyFilter).FirstOrDefaultAsync(cancellationToken);
            if (historyDoc is null)
            {
                return new ConfigMutationResult(false, 404, "version_not_found", $"Configuration version {targetVersion} was not found in history.");
            }

            var currentDoc = await _activeCollection
                .Find(Builders<BsonDocument>.Filter.Eq("_id", ActiveConfigId))
                .FirstOrDefaultAsync(cancellationToken);
            if (currentDoc is null)
            {
                return new ConfigMutationResult(false, 404, "active_config_not_found", "active_config document was not found.");
            }

            var currentVersion = currentDoc.TryGetValue("configVersion", out var cv) && cv.IsNumeric ? cv.ToInt64() : 0;
            if (!_syncWorker.TryMapBsonToRaw(historyDoc, string.Empty, out var historicalRaw, out var mapError) || historicalRaw is null)
            {
                return new ConfigMutationResult(false, 400, "invalid_history_document", mapError ?? "Historical configuration is invalid.");
            }

            var rollbackRaw = historicalRaw with
            {
                ConfigVersion = currentVersion + 1,
                PreviousConfigVersion = currentVersion,
                UpdatedBy = updatedBy,
                UpdatedAt = DateTimeOffset.UtcNow.ToString("O")
            };

            return await UpdateConfigAsync(rollbackRaw, currentVersion, updatedBy, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(ex, "Failed to rollback gateway configuration to version {TargetVersion}.", targetVersion);
            return new ConfigMutationResult(false, 503, "config_store_error", "Failed to execute rollback.");
        }
    }

    private static BsonDocument BuildBsonDocument(RawGatewayConfig raw, string nowIso)
    {
        var lanesArray = new BsonArray();
        foreach (var lane in raw.Lanes)
        {
            var clientsArray = new BsonArray();
            if (lane.AllowedClientIds is not null)
            {
                foreach (var c in lane.AllowedClientIds)
                    clientsArray.Add(c);
            }

            var routesArray = new BsonArray();
            if (lane.Routes is not null)
            {
                foreach (var r in lane.Routes)
                {
                    routesArray.Add(new BsonDocument
                    {
                        { "method", r.Method },
                        { "pathPrefix", r.PathPrefix }
                    });
                }
            }

            var laneDoc = new BsonDocument
            {
                { "id", lane.Id },
                { "baseTps", lane.BaseTps },
                { "priority", lane.Priority },
                { "enabled", lane.Enabled },
                { "enforcementMode", lane.EnforcementMode },
                { "allowedClientIds", clientsArray },
                { "routes", routesArray }
            };
            if (!string.IsNullOrWhiteSpace(lane.UpstreamId))
            {
                laneDoc["upstreamId"] = lane.UpstreamId;
            }
            if (lane.MaxTpsPerClient.HasValue)
            {
                laneDoc["maxTpsPerClient"] = lane.MaxTpsPerClient.Value;
            }
            lanesArray.Add(laneDoc);
        }

        var doc = new BsonDocument
        {
            { "_id", ActiveConfigId },
            { "configVersion", raw.ConfigVersion },
            { "previousConfigVersion", raw.PreviousConfigVersion.HasValue ? BsonValue.Create(raw.PreviousConfigVersion.Value) : BsonNull.Value },
            { "updatedBy", raw.UpdatedBy ?? "control-plane" },
            { "updatedAt", nowIso },
            { "globalMaxTps", raw.GlobalMaxTps },
            { "safetyMarginTps", raw.SafetyMarginTps },
            { "lanes", lanesArray }
        };

        if (raw.Upstreams is { Count: > 0 })
        {
            var upsArray = new BsonArray();
            foreach (var up in raw.Upstreams)
            {
                upsArray.Add(new BsonDocument
                {
                    { "id", up.Id },
                    { "baseUrl", up.BaseUrl },
                    { "globalMaxTps", up.GlobalMaxTps },
                    { "safetyMarginTps", up.SafetyMarginTps },
                    { "authProfile", up.AuthProfile ?? "default" },
                    { "maxConnectionsHighPriority", up.MaxConnectionsHighPriority },
                    { "maxConnectionsNormalPriority", up.MaxConnectionsNormalPriority }
                });
            }
            doc["upstreams"] = upsArray;
        }

        return doc;
    }

    private static string ComputeSha256(string input)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(input));
        return Convert.ToHexString(bytes);
    }
}
