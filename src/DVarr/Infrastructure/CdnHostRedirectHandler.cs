using System.Net.Http;

namespace DVarr.Infrastructure;

/// <summary>
/// IPTV CDNs 302 from the Xtream host (e.g. 761.example.com) to disposable names that are NXDOMAIN
/// in public DNS (sanc-12.example.com). Follow redirects ourselves and keep the original host when
/// the Location is on the same registrable domain.
/// </summary>
public sealed class CdnHostRedirectHandler : DelegatingHandler
{
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var origin = request.RequestUri ?? throw new InvalidOperationException("missing request URI");
        for (var hop = 0; hop < 8; hop++)
        {
            var resp = await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
            var code = (int)resp.StatusCode;
            if (code is < 300 or >= 400) return resp;
            var loc = resp.Headers.Location;
            resp.Dispose();
            if (loc is null) return resp;

            var next = new Uri(request.RequestUri!, loc);
            next = Align(next, origin);
            request = Clone(request, next);
        }
        throw new HttpRequestException("too many redirects");
    }

    internal static Uri Align(Uri dest, Uri origin)
    {
        if (string.Equals(dest.Host, origin.Host, StringComparison.OrdinalIgnoreCase)) return dest;
        if (!SharesRegistrableDomain(dest.Host, origin.Host)) return dest;
        var b = new UriBuilder(dest) { Host = origin.Host };
        if (origin.IsDefaultPort || origin.Port is 80 or 443)
            b.Port = dest.Port is 80 or 443 ? -1 : dest.Port;
        else
            b.Port = origin.Port;
        return b.Uri;
    }

    private static bool SharesRegistrableDomain(string a, string b)
    {
        static string Root(string h)
        {
            var p = h.Split('.', StringSplitOptions.RemoveEmptyEntries);
            return p.Length < 2 ? h.ToLowerInvariant() : $"{p[^2]}.{p[^1]}".ToLowerInvariant();
        }
        return Root(a) == Root(b);
    }

    private static HttpRequestMessage Clone(HttpRequestMessage src, Uri uri)
    {
        var dst = new HttpRequestMessage(src.Method, uri)
        {
            Version = src.Version,
            VersionPolicy = src.VersionPolicy,
        };
        foreach (var h in src.Headers)
            dst.Headers.TryAddWithoutValidation(h.Key, h.Value);
        return dst;
    }
}
