using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using Gateway.Domain.Models;
using Gateway.Domain.Validation;

namespace Gateway.Infrastructure.Resilience;

/// <summary>
/// Bulkhead de sockets separado por prioridade (P1 vs normal/baixa) e por upstream.
/// - Escopa certificado mTLS por AuthProfile (nunca vaza cert para upstreams que nao optaram).
/// - Recria o pool quando os limites HighMax/NormalMax mudam em reload de config.
/// - Bloqueia resolucao DNS para IPs loopback/link-local/multicast quando habilitado (anti-DNS-rebinding SSRF).
/// </summary>
public sealed class PriorityBulkheadInvoker : IDisposable
{
    private readonly int _defaultHighPriorityConnections;
    private readonly int _defaultNormalPriorityConnections;
    private readonly TimeSpan _connectTimeout;
    private readonly TimeSpan _pooledLifetime;
    private readonly X509Certificate2? _clientCertificate;
    private readonly string _mtlsAuthProfile;
    private readonly bool _blockInternalIps;
    private readonly TimeSpan _retireGracePeriod;
    private readonly ConcurrentDictionary<string, InvokerPair> _invokersByUpstream = new(StringComparer.OrdinalIgnoreCase);
    private readonly Queue<(HttpMessageInvoker Invoker, DateTimeOffset DisposeAtUtc)> _retiredInvokers = new();
    private readonly object _retireLock = new();

    public PriorityBulkheadInvoker(
        int defaultHighPriorityConnections = 50,
        int defaultNormalPriorityConnections = 150,
        TimeSpan? connectTimeout = null,
        TimeSpan? pooledLifetime = null,
        X509Certificate2? clientCertificate = null,
        string mtlsAuthProfile = "mtls",
        bool blockInternalIps = false,
        TimeSpan? retireGracePeriod = null)
    {
        _defaultHighPriorityConnections = Math.Max(4, defaultHighPriorityConnections);
        _defaultNormalPriorityConnections = Math.Max(4, defaultNormalPriorityConnections);
        _connectTimeout = connectTimeout ?? TimeSpan.FromSeconds(3);
        _pooledLifetime = pooledLifetime ?? TimeSpan.FromMinutes(2);
        _clientCertificate = clientCertificate;
        _mtlsAuthProfile = string.IsNullOrWhiteSpace(mtlsAuthProfile) ? "mtls" : mtlsAuthProfile.Trim();
        _blockInternalIps = blockInternalIps;
        _retireGracePeriod = retireGracePeriod ?? TimeSpan.FromSeconds(45);
    }

    public HttpMessageInvoker GetInvoker(LaneConfig lane, UpstreamConfig? upstream = null)
    {
        var upId = upstream?.Id ?? lane.UpstreamId ?? UpstreamConfig.DefaultUpstreamId;
        var highMax = upstream?.MaxConnectionsHighPriority ?? _defaultHighPriorityConnections;
        var normalMax = upstream?.MaxConnectionsNormalPriority ?? _defaultNormalPriorityConnections;
        var useMtls = _clientCertificate is not null &&
                      upstream is not null &&
                      string.Equals(upstream.AuthProfile, _mtlsAuthProfile, StringComparison.OrdinalIgnoreCase);

        while (true)
        {
            if (_invokersByUpstream.TryGetValue(upId, out var existing) &&
                existing.HighMax == highMax &&
                existing.NormalMax == normalMax &&
                existing.UseMtls == useMtls)
            {
                return lane.Priority <= 1 ? existing.HighPriority : existing.NormalPriority;
            }

            var created = new InvokerPair(
                CreateInvoker(highMax, useMtls),
                CreateInvoker(normalMax, useMtls),
                highMax,
                normalMax,
                useMtls);

            if (existing is null)
            {
                if (_invokersByUpstream.TryAdd(upId, created))
                {
                    return lane.Priority <= 1 ? created.HighPriority : created.NormalPriority;
                }

                created.Dispose();
                continue;
            }

            if (_invokersByUpstream.TryUpdate(upId, created, existing))
            {
                RetirePairAndDrainExpired(existing);
                return lane.Priority <= 1 ? created.HighPriority : created.NormalPriority;
            }

            created.Dispose();
        }
    }

    public int GetAllocatedPoolCount() => _invokersByUpstream.Count * 2;

    private HttpMessageInvoker CreateInvoker(int maxConnectionsPerServer, bool useMtls)
    {
        var handler = new SocketsHttpHandler
        {
            UseProxy = false,
            AllowAutoRedirect = false,
            AutomaticDecompression = DecompressionMethods.None,
            UseCookies = false,
            MaxConnectionsPerServer = maxConnectionsPerServer,
            ConnectTimeout = _connectTimeout,
            PooledConnectionLifetime = _pooledLifetime
        };

        if (useMtls && _clientCertificate is not null)
        {
            handler.SslOptions.ClientCertificates ??= new X509CertificateCollection();
            handler.SslOptions.ClientCertificates.Add(_clientCertificate);
        }

        if (_blockInternalIps)
        {
            handler.ConnectCallback = async (context, cancellationToken) =>
            {
                var addresses = await Dns.GetHostAddressesAsync(context.DnsEndPoint.Host, cancellationToken);
                var safeAddress = addresses.FirstOrDefault(ip => !IsInternalOrDisallowed(ip))
                    ?? throw new HttpRequestException($"Blocked connection to disallowed address for host '{context.DnsEndPoint.Host}'.");

                var socket = new Socket(safeAddress.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
                {
                    NoDelay = true
                };
                try
                {
                    await socket.ConnectAsync(safeAddress, context.DnsEndPoint.Port, cancellationToken);
                    return new NetworkStream(socket, ownsSocket: true);
                }
                catch
                {
                    socket.Dispose();
                    throw;
                }
            };
        }

        return new HttpMessageInvoker(handler, disposeHandler: true);
    }

    private void RetirePairAndDrainExpired(InvokerPair oldPair)
    {
        var now = DateTimeOffset.UtcNow;
        var disposeAt = now + _retireGracePeriod;
        List<HttpMessageInvoker>? toDispose = null;

        lock (_retireLock)
        {
            while (_retiredInvokers.Count > 0 && _retiredInvokers.Peek().DisposeAtUtc <= now)
            {
                toDispose ??= new List<HttpMessageInvoker>();
                toDispose.Add(_retiredInvokers.Dequeue().Invoker);
            }

            _retiredInvokers.Enqueue((oldPair.HighPriority, disposeAt));
            _retiredInvokers.Enqueue((oldPair.NormalPriority, disposeAt));
        }

        if (toDispose is not null)
        {
            foreach (var inv in toDispose)
            {
                inv.Dispose();
            }
        }
    }

    public int RetiredPoolCount
    {
        get
        {
            lock (_retireLock)
            {
                return _retiredInvokers.Count;
            }
        }
    }

    public void DrainExpiredRetiredInvokers(DateTimeOffset? asOfUtc = null)
    {
        var now = asOfUtc ?? DateTimeOffset.UtcNow;
        List<HttpMessageInvoker>? toDispose = null;

        lock (_retireLock)
        {
            while (_retiredInvokers.Count > 0 && _retiredInvokers.Peek().DisposeAtUtc <= now)
            {
                toDispose ??= new List<HttpMessageInvoker>();
                toDispose.Add(_retiredInvokers.Dequeue().Invoker);
            }
        }

        if (toDispose is not null)
        {
            foreach (var inv in toDispose)
            {
                inv.Dispose();
            }
        }
    }

    private static bool IsInternalOrDisallowed(IPAddress ip) =>
        UpstreamIpGuard.IsInternalOrDisallowed(ip);

    public void Dispose()
    {
        foreach (var pair in _invokersByUpstream.Values)
        {
            pair.Dispose();
        }
        _invokersByUpstream.Clear();

        lock (_retireLock)
        {
            while (_retiredInvokers.Count > 0)
            {
                _retiredInvokers.Dequeue().Invoker.Dispose();
            }
        }

        _clientCertificate?.Dispose();
    }

    private sealed record InvokerPair(
        HttpMessageInvoker HighPriority,
        HttpMessageInvoker NormalPriority,
        int HighMax,
        int NormalMax,
        bool UseMtls) : IDisposable
    {
        public void Dispose()
        {
            HighPriority.Dispose();
            NormalPriority.Dispose();
        }
    }
}
