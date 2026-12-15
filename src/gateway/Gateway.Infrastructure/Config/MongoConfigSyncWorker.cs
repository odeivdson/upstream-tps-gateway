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

    private GatewaySnapshot? _currentSnapshot;
    private string _lastAppliedHash = string.Empty;
    private long _activeConfigVersion;
    private long _lastRejectedVersion = -1;
    private string? _lastValidationError;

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

    public GatewaySnapshot? GetCurrentSnapshot() => Volatile.Read(ref _currentSnapshot);
    public long ActiveConfigVersion => Volatile.Read(ref _activeConfigVersion);
    public long? LastRejectedVersion
    {
        get
        {
            var v = Volatile.Read(ref _lastRejectedVersion);
            return v >= 0 ? v : null;
        }
    }
    public string? LastValidationError => Volatile.Read(ref _lastValidationError);
    public bool IsInitialized => Volatile.Read(ref _currentSnapshot) is not null;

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
                RecordRejection(null, "active_config document not found in MongoDB.", "missing_document");
                return;
            }

            var json = doc.ToJson();
            var hash = ComputeSha256(json);

            // Evita rebuild ocioso se o documento nao mudou desde o ultimo poll valido
            if (string.Equals(hash, Volatile.Read(ref _lastAppliedHash), StringComparison.Ordinal))
            {
                return;
            }

            var raw = MapBsonToRaw(doc, hash);
            var validation = SnapshotValidator.ValidateAndBuild(raw, DateTimeOffset.UtcNow);

            if (!validation.IsValid || validation.Snapshot is null)
            {
                RecordRejection(raw.ConfigVersion, validation.ErrorMessage ?? "Unknown validation error.", "validation_failed");
                return;
            }

            Interlocked.Exchange(ref _currentSnapshot, validation.Snapshot);
            Volatile.Write(ref _lastAppliedHash, hash);
            Volatile.Write(ref _activeConfigVersion, validation.Snapshot.ConfigVersion);
            Volatile.Write(ref _lastRejectedVersion, -1);
            Volatile.Write(ref _lastValidationError, null);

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
            RecordRejection(null, $"MongoDB poll failed: {ex.Message}", "mongo_error");
        }
    }

    private void RecordRejection(long? rejectedVersion, string error, string reasonTag)
    {
        if (rejectedVersion.HasValue)
        {
            Volatile.Write(ref _lastRejectedVersion, rejectedVersion.Value);
        }

        Volatile.Write(ref _lastValidationError, error);
        _telemetry.RecordSnapshotReloadFailure(reasonTag);
        _logger.LogWarning("Rejected gateway configuration update (version={Version}): {Error}", rejectedVersion, error);
    }

    private RawGatewayConfig MapBsonToRaw(BsonDocument doc, string hash)
    {
        var version = doc.TryGetValue("configVersion", out var vVal) && vVal.IsNumeric ? vVal.ToInt64() : 0;
        var globalMax = doc.TryGetValue("globalMaxTps", out var gVal) && gVal.IsNumeric ? gVal.ToInt32() : 0;
        var safetyMargin = doc.TryGetValue("safetyMarginTps", out var sVal) && sVal.IsNumeric
            ? sVal.ToInt32()
            : _options.DefaultSafetyMarginTps;

        var lanes = new List<RawLaneConfig>();
        if (doc.TryGetValue("lanes", out var lanesVal) && lanesVal.IsBsonArray)
        {
            foreach (var item in lanesVal.AsBsonArray)
            {
                if (!item.IsBsonDocument) continue;
                var lDoc = item.AsBsonDocument;

                var id = lDoc.TryGetValue("id", out var idVal) && idVal.IsString ? idVal.AsString : string.Empty;
                var baseTps = lDoc.TryGetValue("baseTps", out var bt) && bt.IsNumeric ? bt.ToInt32() : -1;
                var priority = lDoc.TryGetValue("priority", out var pr) && pr.IsNumeric ? pr.ToInt32() : -1;
                var enabled = !lDoc.TryGetValue("enabled", out var en) || (en.IsBoolean && en.AsBoolean);
                var mode = lDoc.TryGetValue("enforcementMode", out var em) && em.IsString ? em.AsString : "enforce";

                var allowedClients = new List<string>();
                if (lDoc.TryGetValue("allowedClientIds", out var ac) && ac.IsBsonArray)
                {
                    foreach (var c in ac.AsBsonArray)
                    {
                        if (c.IsString) allowedClients.Add(c.AsString);
                    }
                }

                var routes = new List<RawRouteRule>();
                if (lDoc.TryGetValue("routes", out var rt) && rt.IsBsonArray)
                {
                    foreach (var r in rt.AsBsonArray)
                    {
                        if (!r.IsBsonDocument) continue;
                        var rDoc = r.AsBsonDocument;
                        var method = rDoc.TryGetValue("method", out var m) && m.IsString ? m.AsString : "*";
                        var prefix = rDoc.TryGetValue("pathPrefix", out var p) && p.IsString ? p.AsString : string.Empty;
                        routes.Add(new RawRouteRule(method, prefix));
                    }
                }

                lanes.Add(new RawLaneConfig(id, baseTps, priority, enabled, mode, allowedClients, routes));
            }
        }

        return new RawGatewayConfig(version, hash, globalMax, safetyMargin, lanes);
    }

    private static string ComputeSha256(string input)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(input));
        return Convert.ToHexString(bytes);
    }
}
