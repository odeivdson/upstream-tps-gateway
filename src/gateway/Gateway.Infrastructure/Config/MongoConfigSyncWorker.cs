using System.Security.Cryptography;
using System.Text;
using Gateway.Application.Ports;
using Gateway.Domain.Models;
using Gateway.Domain.Validation;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Gateway.Infrastructure.Config;

public sealed record MongoConfigOptions(
    string ConnectionString,
    string DatabaseName,
    string CollectionName,
    int PollIntervalMs = 1500,
    int DefaultSafetyMarginTps = 0);

/// <summary>
/// Worker em background que le periodicamente (PeriodicTimer, sem exigir Replica Set)
/// o documento unico versionado no MongoDB, valida via SnapshotValidator e publica
/// atomicamente o novo snapshot via Interlocked.Exchange.
/// </summary>
public sealed class MongoConfigSyncWorker : BackgroundService, ISnapshotProvider
{
    private readonly IMongoCollection<BsonDocument> _collection;
    private readonly MongoConfigOptions _options;
    private readonly IGatewayTelemetry _telemetry;
    private readonly ILogger<MongoConfigSyncWorker> _logger;

    private SnapshotState _state = new(null, string.Empty, string.Empty, 0, null, null);

    public MongoConfigSyncWorker(
        IMongoClient mongoClient,
        MongoConfigOptions options,
        IGatewayTelemetry telemetry,
        ILogger<MongoConfigSyncWorker> logger)
    {
        _options = options;
        _telemetry = telemetry;
        _logger = logger;
        var db = mongoClient.GetDatabase(options.DatabaseName);
        _collection = db.GetCollection<BsonDocument>(options.CollectionName);
    }

    public GatewaySnapshot? GetCurrentSnapshot() => Volatile.Read(ref _state).Snapshot;
    public long ActiveConfigVersion => Volatile.Read(ref _state).ActiveConfigVersion;
    public long? LastRejectedVersion => Volatile.Read(ref _state).LastRejectedVersion;
    public string? LastValidationError => Volatile.Read(ref _state).LastValidationError;
    public bool IsInitialized => Volatile.Read(ref _state).Snapshot is not null;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();
        // Tentativa imediata no startup para acelerar /health/ready
        await PollOnceAsync(stoppingToken);

        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(Math.Max(250, _options.PollIntervalMs)));
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            await PollOnceAsync(stoppingToken);
        }
    }

    public async Task PollOnceAsync(CancellationToken cancellationToken)
    {
        try
        {
            var filter = Builders<BsonDocument>.Filter.Eq("_id", "active_config");
            var doc = await _collection.Find(filter).FirstOrDefaultAsync(cancellationToken);

            if (doc is null)
            {
                RecordRejection(null, "missing_document", "active_config document not found in MongoDB.", "missing_document");
                return;
            }

            var json = doc.ToJson();
            var hash = ComputeSha256(json);

            var currentState = Volatile.Read(ref _state);

            // Evita rebuild ocioso se o documento nao mudou desde o ultimo poll valido
            if (string.Equals(hash, currentState.LastAppliedHash, StringComparison.Ordinal))
            {
                return;
            }

            // Evita spam infinito de log/metrica quando o mesmo documento invalido continua no MongoDB
            if (string.Equals(hash, currentState.LastRejectedHash, StringComparison.Ordinal))
            {
                return;
            }

            if (!TryMapBsonToRaw(doc, hash, out var raw, out var mapError) || raw is null)
            {
                RecordRejection(raw?.ConfigVersion, hash, mapError ?? "Invalid BSON schema.", "validation_failed");
                return;
            }

            var validation = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow);

            if (!validation.IsValid || validation.Snapshot is null)
            {
                RecordRejection(raw.ConfigVersion, hash, validation.ErrorMessage ?? "Unknown validation error.", "validation_failed");
                return;
            }

            var nextState = new SnapshotState(
                validation.Snapshot,
                hash,
                string.Empty,
                validation.Snapshot.ConfigVersion,
                null,
                null);
            Interlocked.Exchange(ref _state, nextState);

            _logger.LogInformation(
                "Published new gateway snapshot v{ConfigVersion} (globalMaxTps={GlobalMaxTps}, lanes={LaneCount})",
                validation.Snapshot.ConfigVersion,
                validation.Snapshot.GlobalMaxTps,
                validation.Snapshot.Lanes.Count);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            // Nao expoe detalhes internos/hostnames do MongoDB em /_internal/status ou Redis
            _logger.LogWarning(ex, "MongoDB configuration poll failed.");
            RecordRejection(null, string.Empty, "mongo_poll_error", "mongo_error");
        }
    }

    private void RecordRejection(long? rejectedVersion, string rejectedHash, string error, string reasonTag)
    {
        var current = Volatile.Read(ref _state);
        var next = current with
        {
            LastRejectedHash = rejectedHash,
            LastRejectedVersion = rejectedVersion ?? current.LastRejectedVersion,
            LastValidationError = error
        };
        Interlocked.Exchange(ref _state, next);

        _telemetry.RecordSnapshotReloadFailure(reasonTag);
        _logger.LogWarning("Rejected gateway configuration update (version={Version}): {Error}", rejectedVersion, error);
    }

    public bool TryMapBsonToRaw(BsonDocument doc, string hash, out RawGatewayConfig? raw, out string? error)
    {
        raw = null;
        error = null;

        var version = doc.TryGetValue("configVersion", out var vVal) && vVal.IsNumeric ? vVal.ToInt64() : 0;
        var globalMax = doc.TryGetValue("globalMaxTps", out var gVal) && gVal.IsNumeric ? gVal.ToInt32() : 0;

        int safetyMargin;
        if (doc.TryGetValue("safetyMarginTps", out var sVal) && !sVal.IsBsonNull)
        {
            if (!sVal.IsNumeric)
            {
                error = $"Field 'safetyMarginTps' must be numeric, got {sVal.BsonType}.";
                raw = new RawGatewayConfig(version, hash, globalMax, 0, Array.Empty<RawLaneConfig>());
                return false;
            }
            safetyMargin = sVal.ToInt32();
        }
        else
        {
            safetyMargin = _options.DefaultSafetyMarginTps;
        }

        long? previousVersion = doc.TryGetValue("previousConfigVersion", out var pv) && pv.IsNumeric ? pv.ToInt64() : null;
        string? updatedBy = doc.TryGetValue("updatedBy", out var ub) && ub.IsString ? ub.AsString : null;
        string? updatedAt = doc.TryGetValue("updatedAt", out var ua) && ua.IsString ? ua.AsString : null;

        var lanes = new List<RawLaneConfig>();
        if (doc.TryGetValue("lanes", out var lanesVal) && !lanesVal.IsBsonNull)
        {
            if (!lanesVal.IsBsonArray)
            {
                error = $"Field 'lanes' must be an array, got {lanesVal.BsonType}.";
                raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, Array.Empty<RawLaneConfig>());
                return false;
            }

            foreach (var item in lanesVal.AsBsonArray)
            {
                if (!item.IsBsonDocument)
                {
                    error = $"Lane entry must be an object, got {item.BsonType}.";
                    raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, Array.Empty<RawLaneConfig>());
                    return false;
                }

                var lDoc = item.AsBsonDocument;
                var id = lDoc.TryGetValue("id", out var idVal) && idVal.IsString ? idVal.AsString : string.Empty;
                var baseTps = lDoc.TryGetValue("baseTps", out var bt) && bt.IsNumeric ? bt.ToInt32() : -1;
                var priority = lDoc.TryGetValue("priority", out var pr) && pr.IsNumeric ? pr.ToInt32() : -1;

                bool enabled = true;
                if (lDoc.TryGetValue("enabled", out var en) && !en.IsBsonNull)
                {
                    if (!en.IsBoolean)
                    {
                        error = $"Lane '{id}' field 'enabled' must be boolean, got {en.BsonType}.";
                        raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, Array.Empty<RawLaneConfig>());
                        return false;
                    }
                    enabled = en.AsBoolean;
                }

                string mode = "enforce";
                if (lDoc.TryGetValue("enforcementMode", out var em) && !em.IsBsonNull)
                {
                    if (!em.IsString)
                    {
                        error = $"Lane '{id}' field 'enforcementMode' must be string, got {em.BsonType}.";
                        raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, Array.Empty<RawLaneConfig>());
                        return false;
                    }
                    mode = em.AsString;
                }

                var allowedClients = new List<string>();
                if (lDoc.TryGetValue("allowedClientIds", out var ac) && !ac.IsBsonNull)
                {
                    if (!ac.IsBsonArray)
                    {
                        error = $"Lane '{id}' field 'allowedClientIds' must be an array, got {ac.BsonType}.";
                        raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, Array.Empty<RawLaneConfig>());
                        return false;
                    }
                    foreach (var c in ac.AsBsonArray)
                    {
                        if (!c.IsString)
                        {
                            error = $"Lane '{id}' allowedClientIds entry must be string, got {c.BsonType}.";
                            raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, Array.Empty<RawLaneConfig>());
                            return false;
                        }
                        allowedClients.Add(c.AsString);
                    }
                }

                var routes = new List<RawRouteRule>();
                if (lDoc.TryGetValue("routes", out var rt) && !rt.IsBsonNull)
                {
                    if (!rt.IsBsonArray)
                    {
                        error = $"Lane '{id}' field 'routes' must be an array, got {rt.BsonType}.";
                        raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, Array.Empty<RawLaneConfig>());
                        return false;
                    }
                    foreach (var r in rt.AsBsonArray)
                    {
                        if (!r.IsBsonDocument)
                        {
                            error = $"Lane '{id}' route entry must be an object, got {r.BsonType}.";
                            raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, Array.Empty<RawLaneConfig>());
                            return false;
                        }
                        var rDoc = r.AsBsonDocument;
                        var method = rDoc.TryGetValue("method", out var m) && m.IsString ? m.AsString : "*";
                        var prefix = rDoc.TryGetValue("pathPrefix", out var p) && p.IsString ? p.AsString : string.Empty;
                        routes.Add(new RawRouteRule(method, prefix));
                    }
                }

                lanes.Add(new RawLaneConfig(id, baseTps, priority, enabled, mode, allowedClients, routes));
            }
        }

        raw = new RawGatewayConfig(version, hash, globalMax, safetyMargin, lanes, previousVersion, updatedBy, updatedAt);
        return true;
    }

    private static string ComputeSha256(string input)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(input));
        return Convert.ToHexString(bytes);
    }

    private sealed record SnapshotState(
        GatewaySnapshot? Snapshot,
        string LastAppliedHash,
        string LastRejectedHash,
        long ActiveConfigVersion,
        long? LastRejectedVersion,
        string? LastValidationError);
}
