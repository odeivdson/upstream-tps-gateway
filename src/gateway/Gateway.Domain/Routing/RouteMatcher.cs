using Gateway.Domain.Models;

namespace Gateway.Domain.Routing;

/// <summary>
/// Matcher deterministico de rotas pre-compilado fora do hot path.
/// Aplica longest-prefix normalizado (sem trailing slash, case-insensitive)
/// com precedencia de metodo HTTP especifico sobre "*".
/// Zero alocacoes por requisicao no hot path.
/// </summary>
public sealed class RouteMatcher
{
    private readonly CompiledRoute[] _routes;
    private readonly LaneConfig _defaultLane;

    public RouteMatcher(IEnumerable<(RouteRule Rule, LaneConfig Lane)> rules, LaneConfig defaultLane)
    {
        _defaultLane = defaultLane;
        _routes = rules
            .Select(x => new CompiledRoute(
                NormalizeMethod(x.Rule.Method),
                NormalizePathPrefix(x.Rule.PathPrefix),
                x.Lane))
            .OrderByDescending(r => r.NormalizedPrefix.Length)
            .ThenBy(r => r.IsWildcardMethod ? 1 : 0)
            .ThenBy(r => r.Method, StringComparer.OrdinalIgnoreCase)
            .ToArray();
    }

    /// <summary>
    /// Resolve a lane correspondente a requisicao sem alocar memoria no heap.
    /// Retorna a lane "default" caso nenhuma regra casar.
    /// </summary>
    public LaneConfig Match(ReadOnlySpan<char> method, ReadOnlySpan<char> requestPath)
    {
        var result = MatchDetailed(method, requestPath);
        return result.Lane;
    }

    /// <summary>
    /// Resolve a lane indicando quando o path casou com um prefixo configurado
    /// mas o metodo HTTP nao e permitido para esse prefixo (evita bypass via lane default).
    /// Zero alocacoes por requisicao no hot path.
    /// </summary>
    public RouteMatchResult MatchDetailed(ReadOnlySpan<char> method, ReadOnlySpan<char> requestPath)
    {
        var normalizedPath = TrimTrailingSlash(requestPath);
        if (normalizedPath.IsEmpty)
        {
            normalizedPath = "/".AsSpan();
        }

        LaneConfig? prefixMatchedLane = null;

        for (var i = 0; i < _routes.Length; i++)
        {
            ref readonly var route = ref _routes[i];

            if (!IsPrefixMatch(normalizedPath, route.NormalizedPrefix.AsSpan()))
            {
                continue;
            }

            if (route.IsWildcardMethod ||
                method.Equals(route.Method.AsSpan(), StringComparison.OrdinalIgnoreCase))
            {
                return new RouteMatchResult(route.Lane, IsMethodNotAllowed: false);
            }

            prefixMatchedLane ??= route.Lane;
        }

        if (prefixMatchedLane is not null)
        {
            return new RouteMatchResult(prefixMatchedLane, IsMethodNotAllowed: true);
        }

        return new RouteMatchResult(_defaultLane, IsMethodNotAllowed: false);
    }

    public readonly record struct RouteMatchResult(LaneConfig Lane, bool IsMethodNotAllowed);

    public static string NormalizePathPrefix(string pathPrefix)
    {
        if (string.IsNullOrWhiteSpace(pathPrefix))
            return string.Empty;

        var trimmed = pathPrefix.Trim();
        if (!trimmed.StartsWith('/'))
            trimmed = "/" + trimmed;

        // Colapsa barras consecutivas ("//" -> "/")
        while (trimmed.Contains("//", StringComparison.Ordinal))
        {
            trimmed = trimmed.Replace("//", "/", StringComparison.Ordinal);
        }

        if (trimmed.Length > 1)
            trimmed = trimmed.TrimEnd('/');

        return trimmed.ToLowerInvariant();
    }

    public static string NormalizeMethod(string method)
    {
        if (string.IsNullOrWhiteSpace(method))
            return "*";

        return method.Trim().ToUpperInvariant();
    }

    private static ReadOnlySpan<char> TrimTrailingSlash(ReadOnlySpan<char> path)
    {
        while (path.Length > 1 && path[^1] == '/')
        {
            path = path[..^1];
        }
        return path;
    }

    private static bool IsPrefixMatch(ReadOnlySpan<char> path, ReadOnlySpan<char> prefix)
    {
        if (path.Length < prefix.Length)
            return false;

        if (!path.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            return false;

        // Evita match parcial de segmento (ex.: "/api/v1/order" nao deve casar com "/api/v1/orders")
        return path.Length == prefix.Length
            || (prefix.Length == 1 && prefix[0] == '/')
            || path[prefix.Length] == '/';
    }

    private readonly struct CompiledRoute
    {
        public readonly string Method;
        public readonly bool IsWildcardMethod;
        public readonly string NormalizedPrefix;
        public readonly LaneConfig Lane;

        public CompiledRoute(string method, string normalizedPrefix, LaneConfig lane)
        {
            Method = method;
            IsWildcardMethod = method == "*";
            NormalizedPrefix = normalizedPrefix;
            Lane = lane;
        }
    }
}
