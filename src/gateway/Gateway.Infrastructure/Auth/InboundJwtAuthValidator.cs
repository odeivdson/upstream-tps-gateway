using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Gateway.Application.Ports;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace Gateway.Infrastructure.Auth;

public sealed record KeycloakAuthOptions(
    string Issuer,
    string Audience,
    string JwksUrl,
    int RefreshIntervalSeconds = 300,
    IReadOnlyList<string>? ValidIssuers = null,
    long OnDemandRefreshCooldownMs = 15_000,
    int TokenCacheMaxEntries = 2048);

/// <summary>
/// Validador JWT local contra cache JWKS em memoria:
/// - Publicacao atomica do conjunto de chaves e TokenValidationParameters via Volatile.Read / Interlocked.Exchange.
/// - Parsing do header Bearer com ReadOnlySpan&lt;char&gt; e validacao unica via JsonWebTokenHandler.
/// - Renovacao single-flight (Interlocked.CompareExchange) com cooldown anti-DoS apenas em kid desconhecido.
/// - Cache limitado de tokens verificados (SHA-256) invalidado por expiracao ou rotacao de JWKS.
/// - Preserva o JWKS anterior valido caso o Keycloak oscile durante renovacao.
/// </summary>
public sealed class InboundJwtAuthValidator : BackgroundService, ITokenValidator
{
    private const int MaxKidLength = 64;

    private readonly HttpClient _httpClient;
    private readonly KeycloakAuthOptions _options;
    private readonly ILogger<InboundJwtAuthValidator> _logger;
    private readonly JsonWebTokenHandler _tokenHandler = new() { MapInboundClaims = false };
    private readonly ConcurrentDictionary<string, CachedTokenEntry> _tokenCache = new(StringComparer.Ordinal);

    private JwksSnapshot? _jwksSnapshot;
    private int _jwksEpoch;
    private int _refreshInFlight;
    private long _lastOnDemandRefreshTick = long.MinValue;

    public InboundJwtAuthValidator(
        HttpClient httpClient,
        KeycloakAuthOptions options,
        ILogger<InboundJwtAuthValidator> logger)
    {
        _httpClient = httpClient;
        _options = options;
        _logger = logger;
    }

    public bool IsInitialized => Volatile.Read(ref _jwksSnapshot) is not null;

    /// <summary>
    /// Permite injetar um JWKS diretamente em testes unitarios sem depender de HTTP externo.
    /// </summary>
    public void SetJwksForTesting(JsonWebKeySet keySet)
    {
        var keys = keySet.GetSigningKeys().ToArray();
        var kids = new HashSet<string>(
            keys.Where(k => !string.IsNullOrEmpty(k.KeyId)).Select(k => k.KeyId),
            StringComparer.Ordinal);
        var validationParams = BuildValidationParameters(keys);
        var epoch = Interlocked.Increment(ref _jwksEpoch);
        Interlocked.Exchange(ref _jwksSnapshot, new JwksSnapshot(keys, kids, validationParams, DateTimeOffset.UtcNow, epoch));
        _tokenCache.Clear();
    }

    public TokenValidationOutcome ValidateBearerHeader(ReadOnlySpan<char> authorizationHeader)
    {
        if (!TryExtractToken(authorizationHeader, out var tokenString, out var snapshot, out var earlyFailure))
        {
            return earlyFailure;
        }

        var nowUtc = DateTimeOffset.UtcNow;
        var cacheKey = ComputeTokenHash(tokenString);

        if (_tokenCache.TryGetValue(cacheKey, out var cached) &&
            cached.JwksEpoch == snapshot!.Epoch &&
            cached.ExpiresAtUtc > nowUtc)
        {
            return new TokenValidationOutcome(true, cached.ClientId, null);
        }

        var result = _tokenHandler.ValidateTokenAsync(tokenString, snapshot!.ValidationParameters).GetAwaiter().GetResult();
        return FinalizeValidation(result, tokenString, cacheKey, snapshot, nowUtc);
    }

    public async ValueTask<TokenValidationOutcome> ValidateBearerHeaderAsync(
        string? authorizationHeader,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var span = authorizationHeader is null ? ReadOnlySpan<char>.Empty : authorizationHeader.AsSpan();
        if (!TryExtractToken(span, out var tokenString, out var snapshot, out var earlyFailure))
        {
            return earlyFailure;
        }

        var nowUtc = DateTimeOffset.UtcNow;
        var cacheKey = ComputeTokenHash(tokenString);

        if (_tokenCache.TryGetValue(cacheKey, out var cached) &&
            cached.JwksEpoch == snapshot!.Epoch &&
            cached.ExpiresAtUtc > nowUtc)
        {
            return new TokenValidationOutcome(true, cached.ClientId, null);
        }

        // Validacao totalmente assincrona no cache miss (sem sync-over-async)
        var result = await _tokenHandler.ValidateTokenAsync(tokenString, snapshot!.ValidationParameters).ConfigureAwait(false);
        return FinalizeValidation(result, tokenString, cacheKey, snapshot, nowUtc);
    }

    private bool TryExtractToken(
        ReadOnlySpan<char> authorizationHeader,
        out string tokenString,
        out JwksSnapshot? snapshot,
        out TokenValidationOutcome failure)
    {
        tokenString = string.Empty;
        snapshot = null;

        if (authorizationHeader.IsEmpty)
        {
            failure = new TokenValidationOutcome(false, null, "missing_authorization_header");
            return false;
        }

        const string scheme = "Bearer";
        var trimmed = authorizationHeader.Trim();
        if (!trimmed.StartsWith(scheme.AsSpan(), StringComparison.OrdinalIgnoreCase))
        {
            failure = new TokenValidationOutcome(false, null, "invalid_authorization_scheme");
            return false;
        }

        if (trimmed.Length == scheme.Length)
        {
            failure = new TokenValidationOutcome(false, null, "empty_bearer_token");
            return false;
        }

        if (!char.IsWhiteSpace(trimmed[scheme.Length]))
        {
            failure = new TokenValidationOutcome(false, null, "invalid_authorization_scheme");
            return false;
        }

        var tokenSpan = trimmed[scheme.Length..].Trim();
        if (tokenSpan.IsEmpty)
        {
            failure = new TokenValidationOutcome(false, null, "empty_bearer_token");
            return false;
        }

        snapshot = Volatile.Read(ref _jwksSnapshot);
        if (snapshot is null)
        {
            failure = new TokenValidationOutcome(false, null, "jwks_not_loaded");
            return false;
        }

        tokenString = tokenSpan.ToString();
        failure = default;
        return true;
    }

    private TokenValidationOutcome FinalizeValidation(
        TokenValidationResult result,
        string tokenString,
        string cacheKey,
        JwksSnapshot snapshot,
        DateTimeOffset nowUtc)
    {
        if (!result.IsValid)
        {
            if (result.Exception is SecurityTokenSignatureKeyNotFoundException or SecurityTokenInvalidSignatureException)
            {
                if (HasUnknownBoundedKid(tokenString, snapshot.KnownKids))
                {
                    TryTriggerOnDemandRefreshWithCooldown();
                }
                return new TokenValidationOutcome(false, null, "invalid_signature");
            }

            if (result.Exception is SecurityTokenExpiredException)
            {
                return new TokenValidationOutcome(false, null, "token_expired");
            }

            return new TokenValidationOutcome(false, null, $"invalid_token:{result.Exception?.GetType().Name ?? "unknown"}");
        }

        // Nao faz fallback para 'sub' em autorizacao service-to-service
        var claims = result.ClaimsIdentity;
        var clientId = claims.FindFirst("azp")?.Value
            ?? claims.FindFirst("client_id")?.Value;

        if (result.SecurityToken is JsonWebToken jwt && jwt.ValidTo > nowUtc.UtcDateTime)
        {
            if (_tokenCache.Count >= _options.TokenCacheMaxEntries)
            {
                EvictExpiredOrTrim(nowUtc);
            }
            _tokenCache[cacheKey] = new CachedTokenEntry(clientId, new DateTimeOffset(jwt.ValidTo, TimeSpan.Zero), snapshot.Epoch);
        }

        return new TokenValidationOutcome(true, clientId, null);
    }

    private bool HasUnknownBoundedKid(string tokenString, HashSet<string> knownKids)
    {
        try
        {
            if (!_tokenHandler.CanReadToken(tokenString))
                return false;

            var jwt = _tokenHandler.ReadJsonWebToken(tokenString);
            var kid = jwt.Kid;
            if (string.IsNullOrEmpty(kid) || kid.Length > MaxKidLength)
                return false;

            return !knownKids.Contains(kid);
        }
        catch
        {
            return false;
        }
    }

    private void EvictExpiredOrTrim(DateTimeOffset nowUtc)
    {
        foreach (var kv in _tokenCache)
        {
            if (kv.Value.ExpiresAtUtc <= nowUtc)
            {
                _tokenCache.TryRemove(kv.Key, out _);
            }
        }

        if (_tokenCache.Count >= _options.TokenCacheMaxEntries)
        {
            // Eviccao parcial ordenada por expiracao (evita Clear() total e thrashing RSA)
            var toRemoveCount = Math.Max(1, _options.TokenCacheMaxEntries / 8);
            var oldest = _tokenCache
                .OrderBy(kv => kv.Value.ExpiresAtUtc)
                .Take(toRemoveCount)
                .Select(kv => kv.Key)
                .ToList();
            foreach (var key in oldest)
            {
                _tokenCache.TryRemove(key, out _);
            }
        }
    }

    private static string ComputeTokenHash(string token)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(token));
        return Convert.ToHexString(hash);
    }

    private void TryTriggerOnDemandRefreshWithCooldown()
    {
        var now = Environment.TickCount64;
        var last = Volatile.Read(ref _lastOnDemandRefreshTick);
        if (last != long.MinValue && (now - last) < _options.OnDemandRefreshCooldownMs)
        {
            return;
        }

        if (Interlocked.CompareExchange(ref _lastOnDemandRefreshTick, now, last) == last)
        {
            _ = TryTriggerSingleFlightRefreshAsync(CancellationToken.None);
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();
        while (!IsInitialized && !stoppingToken.IsCancellationRequested)
        {
            await TryTriggerSingleFlightRefreshAsync(stoppingToken);
            if (!IsInitialized)
            {
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(Math.Max(30, _options.RefreshIntervalSeconds)));
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            await TryTriggerSingleFlightRefreshAsync(stoppingToken);
        }
    }

    public async Task<bool> TryTriggerSingleFlightRefreshAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.CompareExchange(ref _refreshInFlight, 1, 0) != 0)
        {
            return false;
        }

        try
        {
            var jwksJson = await _httpClient.GetStringAsync(_options.JwksUrl, cancellationToken);
            var keySet = new JsonWebKeySet(jwksJson);
            var keys = keySet.GetSigningKeys().ToArray();
            if (keys.Length == 0)
            {
                _logger.LogWarning("Keycloak JWKS returned zero signing keys; keeping previous cache.");
                return false;
            }

            var kids = new HashSet<string>(
                keys.Where(k => !string.IsNullOrEmpty(k.KeyId)).Select(k => k.KeyId),
                StringComparer.Ordinal);
            var validationParams = BuildValidationParameters(keys);
            var epoch = Interlocked.Increment(ref _jwksEpoch);

            Interlocked.Exchange(ref _jwksSnapshot, new JwksSnapshot(keys, kids, validationParams, DateTimeOffset.UtcNow, epoch));
            _tokenCache.Clear();
            _logger.LogInformation("Refreshed Keycloak JWKS cache ({KeyCount} keys, epoch={Epoch}).", keys.Length, epoch);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Failed to refresh Keycloak JWKS ({Message}); keeping previous valid keys.", ex.Message);
            return false;
        }
        finally
        {
            Volatile.Write(ref _refreshInFlight, 0);
        }
    }

    private TokenValidationParameters BuildValidationParameters(SecurityKey[] signingKeys) => new()
    {
        ValidateIssuer = true,
        ValidIssuers = _options.ValidIssuers is { Count: > 0 } ? _options.ValidIssuers : [_options.Issuer],
        ValidateAudience = true,
        ValidAudience = _options.Audience,
        ValidateLifetime = true,
        ClockSkew = TimeSpan.FromSeconds(15),
        ValidateIssuerSigningKey = true,
        IssuerSigningKeys = signingKeys,
        ValidAlgorithms = [SecurityAlgorithms.RsaSha256]
    };

    private sealed record JwksSnapshot(
        SecurityKey[] SigningKeys,
        HashSet<string> KnownKids,
        TokenValidationParameters ValidationParameters,
        DateTimeOffset LoadedAtUtc,
        int Epoch);

    private readonly record struct CachedTokenEntry(
        string? ClientId,
        DateTimeOffset ExpiresAtUtc,
        int JwksEpoch);
}
