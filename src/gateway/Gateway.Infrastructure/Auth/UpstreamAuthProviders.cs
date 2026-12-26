using System.Collections.Concurrent;
using System.Net.Http.Headers;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using Gateway.Application.Ports;
using Gateway.Domain.Models;

namespace Gateway.Infrastructure.Auth;

/// <summary>
/// Injeta API Key configurada via ambiente no request de saida para o fornecedor.
/// Valida nome do header contra headers reservados e caracteres de controle.
/// </summary>
public sealed class ApiKeyUpstreamAuthProvider : IUpstreamAuthProvider
{
    private static readonly HashSet<string> ForbiddenHeaderNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "Host", "Content-Length", "Transfer-Encoding", "Connection", "Keep-Alive", "Upgrade"
    };

    private readonly string _headerName;
    private readonly string _apiKey;

    public ApiKeyUpstreamAuthProvider(string headerName, string apiKey)
    {
        if (string.IsNullOrWhiteSpace(headerName))
            throw new ArgumentException("API key header name cannot be empty.", nameof(headerName));
        if (string.IsNullOrWhiteSpace(apiKey))
            throw new ArgumentException("API key value cannot be empty.", nameof(apiKey));

        var trimmed = headerName.Trim();
        if (ForbiddenHeaderNames.Contains(trimmed) || trimmed.Any(c => c <= 0x20 || c >= 0x7f || c == ':'))
            throw new ArgumentException($"Invalid API key header name: '{headerName}'.", nameof(headerName));

        _headerName = trimmed;
        _apiKey = apiKey;
    }

    public void ApplyOutboundAuth(HttpRequestMessage upstreamRequest, LaneConfig lane)
    {
        upstreamRequest.Headers.Remove(_headerName);
        upstreamRequest.Headers.TryAddWithoutValidation(_headerName, _apiKey);
    }
}

public sealed record OAuth2UpstreamAuthOptions(
    string TokenEndpoint,
    string ClientId,
    string ClientSecret,
    string? Scope = null,
    int RefreshSafetySeconds = 30);

/// <summary>
/// Autenticador OAuth2 Client Credentials para upstreams externos com cache de token em memoria
/// e renovacao single-flight protegida por SemaphoreSlim.
/// </summary>
public sealed class OAuth2ClientCredentialsAuthProvider : IUpstreamAuthProvider, IDisposable
{
    private readonly HttpClient _httpClient;
    private readonly OAuth2UpstreamAuthOptions _options;
    private readonly SemaphoreSlim _refreshLock = new(1, 1);
    private CachedToken? _cachedToken;

    public OAuth2ClientCredentialsAuthProvider(HttpClient httpClient, OAuth2UpstreamAuthOptions options)
    {
        _httpClient = httpClient;
        _options = options;
    }

    public void ApplyOutboundAuth(HttpRequestMessage upstreamRequest, LaneConfig lane)
    {
        var token = Volatile.Read(ref _cachedToken);
        if (token is not null && token.ExpiresAtUtc > DateTimeOffset.UtcNow)
        {
            upstreamRequest.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token.AccessToken);
            return;
        }

        throw new InvalidOperationException("OAuth2 token is not cached; use ApplyOutboundAuthAsync.");
    }

    public async ValueTask ApplyOutboundAuthAsync(
        HttpRequestMessage upstreamRequest,
        LaneConfig lane,
        UpstreamConfig? upstream,
        CancellationToken cancellationToken = default)
    {
        var accessToken = await GetOrRefreshTokenAsync(cancellationToken);
        upstreamRequest.Headers.Authorization = new AuthenticationHeaderValue("Bearer", accessToken);
    }

    public async Task<string> GetOrRefreshTokenAsync(CancellationToken cancellationToken)
    {
        var now = DateTimeOffset.UtcNow;
        var current = Volatile.Read(ref _cachedToken);
        if (current is not null && current.ExpiresAtUtc > now)
        {
            return current.AccessToken;
        }

        await _refreshLock.WaitAsync(cancellationToken);
        try
        {
            now = DateTimeOffset.UtcNow;
            current = Volatile.Read(ref _cachedToken);
            if (current is not null && current.ExpiresAtUtc > now)
            {
                return current.AccessToken;
            }

            var fields = new List<KeyValuePair<string, string>>
            {
                new("grant_type", "client_credentials"),
                new("client_id", _options.ClientId),
                new("client_secret", _options.ClientSecret)
            };
            if (!string.IsNullOrWhiteSpace(_options.Scope))
            {
                fields.Add(new("scope", _options.Scope));
            }

            using var content = new FormUrlEncodedContent(fields);
            using var response = await _httpClient.PostAsync(_options.TokenEndpoint, content, cancellationToken);
            response.EnsureSuccessStatusCode();

            await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
            using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: cancellationToken);
            var accessToken = doc.RootElement.GetProperty("access_token").GetString()
                ?? throw new InvalidOperationException("OAuth2 token response missing access_token.");
            var expiresIn = doc.RootElement.TryGetProperty("expires_in", out var expEl) && expEl.TryGetInt32(out var expSec)
                ? expSec
                : 300;

            var safety = Math.Clamp(_options.RefreshSafetySeconds, 5, Math.Max(5, expiresIn / 2));
            var expiresAt = now.AddSeconds(Math.Max(5, expiresIn - safety));
            Volatile.Write(ref _cachedToken, new CachedToken(accessToken, expiresAt));
            return accessToken;
        }
        finally
        {
            _refreshLock.Release();
        }
    }

    public void Dispose() => _refreshLock.Dispose();

    private sealed record CachedToken(string AccessToken, DateTimeOffset ExpiresAtUtc);
}

/// <summary>
/// Roteia autenticacao outbound por perfil (AuthProfile) do upstream em topologias multi-fornecedor
/// e descarta providers IDisposable no encerramento.
/// </summary>
public sealed class UpstreamAuthProviderRouter : IUpstreamAuthProvider, IDisposable
{
    private readonly IUpstreamAuthProvider _defaultProvider;
    private readonly ConcurrentDictionary<string, IUpstreamAuthProvider> _providers;

    public UpstreamAuthProviderRouter(
        IUpstreamAuthProvider defaultProvider,
        IReadOnlyDictionary<string, IUpstreamAuthProvider>? profileProviders = null)
    {
        _defaultProvider = defaultProvider;
        _providers = profileProviders is null
            ? new ConcurrentDictionary<string, IUpstreamAuthProvider>(StringComparer.OrdinalIgnoreCase)
            : new ConcurrentDictionary<string, IUpstreamAuthProvider>(profileProviders, StringComparer.OrdinalIgnoreCase);
    }

    public void RegisterProfile(string profileName, IUpstreamAuthProvider provider) =>
        _providers[profileName] = provider;

    public void ApplyOutboundAuth(HttpRequestMessage upstreamRequest, LaneConfig lane) =>
        _defaultProvider.ApplyOutboundAuth(upstreamRequest, lane);

    public ValueTask ApplyOutboundAuthAsync(
        HttpRequestMessage upstreamRequest,
        LaneConfig lane,
        UpstreamConfig? upstream,
        CancellationToken cancellationToken = default)
    {
        var profile = upstream?.AuthProfile;
        if (!string.IsNullOrWhiteSpace(profile) && _providers.TryGetValue(profile, out var matched))
        {
            return matched.ApplyOutboundAuthAsync(upstreamRequest, lane, upstream, cancellationToken);
        }

        return _defaultProvider.ApplyOutboundAuthAsync(upstreamRequest, lane, upstream, cancellationToken);
    }

    public void Dispose()
    {
        var disposed = new HashSet<object>(ReferenceEqualityComparer.Instance);
        if (_defaultProvider is IDisposable d && disposed.Add(_defaultProvider))
        {
            d.Dispose();
        }
        foreach (var provider in _providers.Values)
        {
            if (provider is IDisposable pd && disposed.Add(provider))
            {
                pd.Dispose();
            }
        }
        _providers.Clear();
    }
}

/// <summary>
/// Carrega certificado cliente mTLS opcional (PFX) via caminho configurado em ambiente.
/// </summary>
public static class MtlsCertificateLoader
{
    public static X509Certificate2? LoadFromPath(string? pfxPath, string? password)
    {
        if (string.IsNullOrWhiteSpace(pfxPath))
            return null;

        return X509CertificateLoader.LoadPkcs12FromFile(pfxPath, password);
    }
}
