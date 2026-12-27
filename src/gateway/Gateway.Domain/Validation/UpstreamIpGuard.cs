using System.Net;
using System.Net.Sockets;

namespace Gateway.Domain.Validation;

/// <summary>
/// Guarda SSRF compartilhado para bloquear IPs internos, loopback, link-local (IMDS),
/// multicast, RFC 1918, CGNAT, IPv6 ULA e enderecos IPv4-mapped IPv6 (::ffff:x.x.x.x).
/// </summary>
public static class UpstreamIpGuard
{
    public static bool IsInternalOrDisallowed(IPAddress ip)
    {
        // Unwrap ::ffff:127.0.0.1 / ::ffff:169.254.169.254 / ::ffff:10.0.0.1 para IPv4 real
        if (ip.IsIPv4MappedToIPv6)
        {
            ip = ip.MapToIPv4();
        }

        if (IPAddress.IsLoopback(ip) ||
            ip.Equals(IPAddress.Any) ||
            ip.Equals(IPAddress.IPv6Any))
        {
            return true;
        }

        if (ip.AddressFamily == AddressFamily.InterNetwork)
        {
            var b = ip.GetAddressBytes();
            return b[0] == 0                                  // 0.0.0.0/8 ("this host")
                || b[0] == 10                                 // 10.0.0.0/8 (RFC 1918)
                || (b[0] == 100 && b[1] >= 64 && b[1] <= 127) // 100.64.0.0/10 (CGNAT)
                || (b[0] == 169 && b[1] == 254)               // 169.254.0.0/16 (link-local / cloud IMDS)
                || (b[0] == 172 && b[1] >= 16 && b[1] <= 31)  // 172.16.0.0/12 (RFC 1918)
                || (b[0] == 192 && b[1] == 168)               // 192.168.0.0/16 (RFC 1918)
                || (b[0] >= 224 && b[0] <= 239);              // 224.0.0.0/4 (multicast)
        }

        if (ip.AddressFamily == AddressFamily.InterNetworkV6)
        {
            if (ip.IsIPv6LinkLocal || ip.IsIPv6Multicast || ip.IsIPv6SiteLocal)
                return true;

            // fc00::/7 (IPv6 Unique Local Address)
            var b = ip.GetAddressBytes();
            return (b[0] & 0xFE) == 0xFC;
        }

        return false;
    }
}
