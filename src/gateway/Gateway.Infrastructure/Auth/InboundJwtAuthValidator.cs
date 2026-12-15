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
    long OnDemandRefreshCooldownMs = 15_000);

/// <summary>
/// Validador JWT local contra cache JWKS em memoria:
/// - Publicacao atomica do conjunto de chaves e TokenValidationParameters via Volatile.Read / Interlocked.Exchange.
/// - Parsing do header Bearer com ReadOnlySpan&lt;char&gt; e validacao unica via JsonWebTokenHandler.
/// - Renovacao single-flight (Interlocked.CompareExchange) com cooldown anti-DoS em kid desconhecido.
/// - Preserva o JWKS anterior valido caso o Keycloak oscile durante renovacao.
/// </summary>
public sealed class InboundJwtAuthValidator : BackgroundService, ITokenValidator
{
    private readonly HttpClient _httpClient;
    private readonly KeycloakAuthOptions _options;
    private readonly ILogger<InboundJwtAuthValidator> _logger;
    private readonly JsonWebTokenHandler _tokenHandler = new() { MapInboundClaims = false };

    private JwksSnapshot? _jwksSnapshot;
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
        Interlocked.Exchange(ref _jwksSnapshot, new JwksSnapshot(keys, kids, validationParams, DateTimeOffset.UtcNow));
    }

    public TokenValidationOutcome ValidateBearerHeader(ReadOnlySpan<char> authorizationHeader)
    {
        if (authorizationHeader.IsEmpty)
            return new TokenValidationOutcome(false, null, "missing_authorization_header");

        const string prefix = "Bearer ";
        var trimmed = authorizationHeader.Trim();
        if (!trimmed.StartsWith(prefix.AsSpan(), StringComparison.OrdinalIgnoreCase))
            return new TokenValidationOutcome(false, null, "invalid_authorization_scheme");

        var tokenSpan = trimmed[prefix.Length..].Trim();
        if (tokenSpan.IsEmpty)
            return new TokenValidationOutcome(false, null, "empty_bearer_token");

        var snapshot = Volatile.Read(ref _jwksSnapshot);
        if (snapshot is null)
            return new TokenValidationOutcome(false, null, "jwks_not_loaded");

        var tokenString = tokenSpan.ToString();

        // Validacao unica sem duplo parsing e sem alocacao de TokenValidationParameters por request
        var result = _tokenHandler.ValidateTokenAsync(tokenString, snapshot.ValidationParameters).GetAwaiter().GetResult();

        if (!result.IsValid)
        {
            if (result.Exception is SecurityTokenInvalidSignatureException or SecurityTokenSignatureKeyNotFoundException)
            {
                TryTriggerOnDemandRefreshWithCooldown();
                return new TokenValidationOutcome(false, null, "invalid_signature");
            }

            if (result.Exception is SecurityTokenExpiredException)
            {
                return new TokenValidationOutcome(false, null, "token_expired");
            }

            return new TokenValidationOutcome(false, null, $"invalid_token:{result.Exception?.GetType().Name ?? "unknown"}");
        }

        var claims = result.ClaimsIdentity;
        var clientId = claims.FindFirst("azp")?.Value
            ?? claims.FindFirst("client_id")?.Value
            ?? claims.FindFirst("sub")?.Value;

        return new TokenValidationOutcome(true, clientId, null);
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

            Interlocked.Exchange(ref _jwksSnapshot, new JwksSnapshot(keys, kids, validationParams, DateTimeOffset.UtcNow));
            _logger.LogInformation("Refreshed Keycloak JWKS cache ({KeyCount} keys).", keys.Length);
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
        IssuerSigningKeys = signingKeys
    };

    private sealed record JwksSnapshot(
        SecurityKey[] SigningKeys,
        HashSet<string> KnownKids,
        TokenValidationParameters ValidationParameters,
        DateTimeOffset LoadedAtUtc);
}
