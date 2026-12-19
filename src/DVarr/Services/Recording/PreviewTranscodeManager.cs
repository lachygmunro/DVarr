using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using System.Text.RegularExpressions;
using DVarr.Data;
using DVarr.Data.Entities;
using DVarr.Infrastructure;
using DVarr.Services.Ingest;
using DVarr.Services.Tuner;
using Microsoft.EntityFrameworkCore;

namespace DVarr.Services.Recording;

public enum PreviewStatus { Ok, NotFound, Disabled, Busy, Error }
public sealed record PreviewResult(PreviewStatus Status, string? PlaylistPath);

/// <summary>
/// On-demand HLS transcode for the live-preview player. Browsers can't decode the HEVC/4K (or AC-3) channels that
/// make up much of the lineup, so when mpegts.js can't play a feed the client falls back here: ONE ffmpeg reads the
/// provider stream (a single connection, so the 1-stream-per-login rule holds) and transcodes to 720p H.264 + AAC
/// HLS, which every browser plays via hls.js. The session holds the credential's slot and is reclaimed by an idle
/// sweeper (or app shutdown), so a closed/forgotten tab frees the slot. Singleton.
/// </summary>
public sealed class PreviewTranscodeManager : IAsyncDisposable
{
    private sealed class Session
    {
        public Process Ff = null!;
        public TunerLease? Lease;
        public string Dir = "";
        public int SourceId;
        public long LastAccessUtc;
        public UpstreamProxy? Proxy;
    }

    private readonly ConcurrentDictionary<int, Session> _sessions = new();
    private readonly ConcurrentDictionary<int, CancellationTokenSource> _mpegtsBySource = new();
    private readonly SemaphoreSlim _startGate = new(1, 1);
    private readonly FfmpegLocator _ffmpeg;
    private readonly TunerLeaseManager _tuner;
    private readonly RuntimePaths _paths;
    private readonly IServiceScopeFactory _scopes;
    private readonly IHttpClientFactory _http;
    private readonly ILogger<PreviewTranscodeManager> _log;

    // Transcode on the GPU (NVDEC decode + scale_cuda + NVENC encode) when an NVIDIA device is present in the
    // container — this is what keeps preview off the CPU. Falls back to libx264 if there's no GPU or a GPU attempt
    // fails at runtime (e.g., the NVENC session limit is hit while Plex is also encoding).
    private readonly bool _gpu = OperatingSystem.IsLinux() && File.Exists("/dev/nvidia0");

    public PreviewTranscodeManager(FfmpegLocator ffmpeg, TunerLeaseManager tuner, RuntimePaths paths,
        IServiceScopeFactory scopes, IHttpClientFactory http, ILogger<PreviewTranscodeManager> log)
    { _ffmpeg = ffmpeg; _tuner = tuner; _paths = paths; _scopes = scopes; _http = http; _log = log; }

    public async Task<PreviewResult> EnsureAsync(int channelId, CancellationToken ct)
    {
        if (_sessions.TryGetValue(channelId, out var live) && !SafeHasExited(live.Ff))
        {
            Interlocked.Exchange(ref live.LastAccessUtc, EpochTime.Now());
            return new PreviewResult(PreviewStatus.Ok, Path.Combine(live.Dir, "index.m3u8"));
        }

        // Do not use the playlist GET's CancellationToken for start: hls.js aborts at ~10s and would
        // kill ffmpeg before the first segment exists. A later retry then finds this session.
        await _startGate.WaitAsync(CancellationToken.None);
        try
        {
            // Re-check after acquiring the gate (another request may have started it).
            if (_sessions.TryGetValue(channelId, out live) && !SafeHasExited(live.Ff))
            {
                live.LastAccessUtc = EpochTime.Now();
                return new PreviewResult(PreviewStatus.Ok, Path.Combine(live.Dir, "index.m3u8"));
            }
            if (live != null) await KillAsync(channelId); // clean up a dead session

            string url; int sourceId; string? ua; bool needsLease;
            using (var scope = _scopes.CreateScope())
            {
                var db = scope.ServiceProvider.GetRequiredService<DVarrDbContext>();
                var xtream = scope.ServiceProvider.GetRequiredService<XtreamClient>();
                var ch = await db.Channels.FindAsync(new object?[] { channelId }, CancellationToken.None);
                if (ch is null) return new PreviewResult(PreviewStatus.NotFound, null);
                var src = await db.Sources.FindAsync(new object?[] { ch.SourceId }, CancellationToken.None);
                if (src is null) return new PreviewResult(PreviewStatus.NotFound, null);
                if (!src.Enabled) return new PreviewResult(PreviewStatus.Disabled, null);
                sourceId = src.Id;
                ua = src.UserAgent;
                needsLease = string.IsNullOrWhiteSpace(ch.DirectUrl);
                url = needsLease ? xtream.StreamUrl(src, ch.StreamId) : ch.DirectUrl!;
            }

            // Acquire the slot. Drop any MPEG-TS preview on this login first (the browser falls back here on
            // codec/HLS, and mpegts.js can leave the first request open). Retry briefly while it releases.
            TunerLease? lease = null;
            if (needsLease)
            {
                CancelMpegts(sourceId);
                for (var i = 0; i < 8 && lease is null; i++)
                {
                    lease = await _tuner.TryAcquireAsync(sourceId, LeasePurpose.Live, null, channelId, null, CancellationToken.None);
                    if (lease is null) await Task.Delay(250);
                }
                if (lease is null) return new PreviewResult(PreviewStatus.Busy, null);
                _tuner.RegisterOwner(lease.Id, "preview-hls");
            }

            try
            {
                var dir = Path.Combine(_paths.SegmentDir, "preview", channelId.ToString());
                Directory.CreateDirectory(dir);
                var playlist = Path.Combine(dir, "index.m3u8");

                // Try the GPU (NVENC) first when a GPU is present, then fall back to CPU (libx264). The credential
                // lease is held across attempts so a failed GPU start doesn't drop (and re-fight for) the slot.
                foreach (var useNvenc in (_gpu ? new[] { true, false } : new[] { false }))
                {
                    foreach (var f in Directory.EnumerateFiles(dir)) { try { File.Delete(f); } catch { } }
                    // ffmpeg's OpenSSL is rejected by some CDNs (tlsv1 alert internal error). Fetch with
                    // HttpClient (same stack as the MPEG-TS preview proxy) and only hand ffmpeg localhost HTTP.
                    var proxy = new UpstreamProxy(_http, url, ua, _log);
                    proxy.Start();
                    var (ff, errLines) = StartFfmpeg(proxy.InputUrl, ua, dir, useNvenc);

                    // Wait for the playlist + first segment (HEVC CPU transcode often needs >10s).
                    var ready = false;
                    for (var i = 0; i < 120; i++)
                    {
                        if (SafeHasExited(ff)) break;
                        if (File.Exists(playlist) && Directory.EnumerateFiles(dir, "*.ts").Any()) { ready = true; break; }
                        await Task.Delay(250);
                    }
                    if (ready)
                    {
                        var session = new Session { Ff = ff, Lease = lease, Dir = dir, SourceId = sourceId, LastAccessUtc = EpochTime.Now(), Proxy = proxy };
                        _sessions[channelId] = session;
                        lease = null; // ownership transferred to the session; the catch below must not double-release it
                        _log.LogInformation("[PreviewTranscode] channel {Id} transcoding on {Where}", channelId, useNvenc ? "GPU (NVENC)" : "CPU (libx264)");
                        return new PreviewResult(PreviewStatus.Ok, playlist);
                    }

                    var errTail = string.Join(" | ", errLines.TakeLast(8));
                    _log.LogWarning("[PreviewTranscode] start did not produce a playlist for channel {Id} ({Where}); ffmpeg: {Err}",
                        channelId, useNvenc ? "NVENC" : "libx264", string.IsNullOrEmpty(errTail) ? "(no stderr)" : errTail);
                    try { if (!SafeHasExited(ff)) ff.Kill(true); } catch { }
                    try { ff.Dispose(); } catch { }
                    proxy.Dispose();
                    if (useNvenc) _log.LogWarning("[PreviewTranscode] NVENC start failed for channel {Id}; falling back to CPU (libx264)", channelId);
                }

                if (lease is not null) await _tuner.ReleaseAsync(lease, CancellationToken.None);
                return new PreviewResult(PreviewStatus.Error, null);
            }
            catch (Exception ex)
            {
                _log.LogWarning(ex, "[PreviewTranscode] start failed for channel {Id}", channelId);
                if (lease is not null) await _tuner.ReleaseAsync(lease, CancellationToken.None);
                return new PreviewResult(PreviewStatus.Error, null);
            }
        }
        finally { _startGate.Release(); }
    }

    /// <summary>True when a live transcode session still holds this lease (ffmpeg has not exited).</summary>
    public bool OwnsLease(int leaseId)
        => _sessions.Values.Any(s => s.Lease is { } l && l.Id == leaseId && !SafeHasExited(s.Ff));

    /// <summary>
    /// Bind this MPEG-TS preview's cancel source to the credential. Cancels any previous MPEG-TS preview on
    /// the same source so a reconnect or a second Watch click can take the single slot.
    /// </summary>
    public void AttachMpegts(int sourceId, CancellationTokenSource cts)
    {
        if (_mpegtsBySource.TryGetValue(sourceId, out var prev) && !ReferenceEquals(prev, cts))
            try { prev.Cancel(); } catch { }
        _mpegtsBySource[sourceId] = cts;
    }

    public void DetachMpegts(int sourceId, CancellationTokenSource cts)
    {
        if (_mpegtsBySource.TryGetValue(sourceId, out var cur) && ReferenceEquals(cur, cts))
            _mpegtsBySource.TryRemove(sourceId, out _);
    }

    public void CancelMpegts(int sourceId)
    {
        if (_mpegtsBySource.TryRemove(sourceId, out var prev))
            try { prev.Cancel(); } catch { }
    }

    public async Task StopHlsForSourceAsync(int sourceId)
    {
        foreach (var id in _sessions.Where(kv => kv.Value.SourceId == sourceId).Select(kv => kv.Key).ToList())
            await KillAsync(id);
    }

    /// <summary>Drop every live preview (MPEG-TS proxy and HLS ffmpeg) on this login. Does not stop recordings.</summary>
    public async Task StopLivePreviewsAsync(int sourceId)
    {
        CancelMpegts(sourceId);
        await StopHlsForSourceAsync(sourceId);
    }

    /// <summary>Resolve a session file (playlist or segment), updating last-access. Null if no session / path escapes.</summary>
    public string? GetFilePath(int channelId, string file)
    {
        if (file.Contains('/') || file.Contains('\\') || file.Contains("..")) return null; // flat seg names only
        if (!_sessions.TryGetValue(channelId, out var s)) return null;
        Interlocked.Exchange(ref s.LastAccessUtc, EpochTime.Now());
        var root = Path.GetFullPath(s.Dir) + Path.DirectorySeparatorChar; // trailing sep: 'preview/12' must not match 'preview/123'
        var full = Path.GetFullPath(Path.Combine(s.Dir, file));
        if (!full.StartsWith(root, StringComparison.OrdinalIgnoreCase)) return null;
        return File.Exists(full) ? full : null;
    }

    private (Process Ff, ConcurrentQueue<string> Err) StartFfmpeg(string url, string? userAgent, string dir, bool useNvenc)
    {
        var psi = new ProcessStartInfo(_ffmpeg.Ffmpeg) { RedirectStandardError = true, RedirectStandardOutput = true, UseShellExecute = false, CreateNoWindow = true };
        var args = new List<string> { "-hide_banner", "-loglevel", "error" };
        // Always send a player UA (issue #8) — ffmpeg's default Lavf UA is blocked by many providers.
        args.Add("-user_agent");
        args.Add(string.IsNullOrWhiteSpace(userAgent) ? DVarr.Services.Ingest.XtreamClient.DefaultUserAgent : userAgent!);
        // GPU path: decode on NVDEC and keep frames in CUDA memory so scale + encode also run on the GPU.
        if (useNvenc) args.AddRange(new[] { "-hwaccel", "cuda", "-hwaccel_output_format", "cuda" });
        // Input is always loopback HTTP (UpstreamProxy). ffmpeg must not open the provider over TLS itself.
        args.AddRange(new[] { "-protocol_whitelist", "file,http,tcp,crypto", "-allowed_extensions", "ALL", "-fflags", "+genpts", "-analyzeduration", "5000000", "-probesize", "5000000", "-i", url, "-map", "0:v:0", "-map", "0:a:0?" });
        // Always transcode (we can't probe codecs without a 2nd provider connection): 720p H.264 + stereo AAC plays
        // in every browser. Video on the GPU when available, else libx264.
        if (useNvenc)
            args.AddRange(new[]
            {
                // scale_cuda's format=yuv420p down-converts 10-bit HEVC (common on sports channels) to 8-bit ON the
                // GPU — h264_nvenc can't encode 10-bit, and this avoids a CPU round-trip. p4/ll = fast low-latency.
                "-vf", "scale_cuda=-2:720:format=yuv420p",
                "-c:v", "h264_nvenc", "-preset", "p4", "-tune", "ll", "-profile:v", "main", "-g", "50", "-no-scenecut", "1",
            });
        else
            args.AddRange(new[]
            {
                "-c:v", "libx264", "-preset", "veryfast", "-profile:v", "main", "-pix_fmt", "yuv420p",
                "-vf", "scale=-2:720", "-g", "50", "-sc_threshold", "0",
            });
        args.AddRange(new[]
        {
            "-c:a", "aac", "-ac", "2", "-b:a", "128k",
            "-f", "hls", "-hls_time", "2", "-hls_list_size", "6",
            "-hls_flags", "delete_segments+omit_endlist+independent_segments",
            "-hls_segment_type", "mpegts", "-hls_segment_filename", Path.Combine(dir, "seg%d.ts"),
            Path.Combine(dir, "index.m3u8"),
        });
        foreach (var a in args) psi.ArgumentList.Add(a);
        var p = Process.Start(psi)!;
        var err = new ConcurrentQueue<string>();
        _ = Task.Run(async () =>
        {
            try
            {
                while (await p.StandardError.ReadLineAsync() is { } line)
                {
                    while (err.Count > 40) err.TryDequeue(out _);
                    err.Enqueue(line);
                }
            }
            catch { }
        });
        _ = Task.Run(async () => { try { while (await p.StandardOutput.ReadLineAsync() is { } _) { } } catch { } });
        return (p, err);
    }

    /// <summary>Reclaim sessions with no recent access (closed/forgotten player) — frees the credential's slot.</summary>
    public async Task SweepAsync(int idleSeconds = 30)
    {
        var now = EpochTime.Now();
        foreach (var kv in _sessions)
        {
            var idle = now - Interlocked.Read(ref kv.Value.LastAccessUtc) > idleSeconds;
            if (idle || SafeHasExited(kv.Value.Ff)) await KillAsync(kv.Key);
        }
    }

    /// <summary>Boot purge: no sessions exist yet, so any leftover preview dirs are orphans from a previous run.</summary>
    public void PurgeOrphanDirs()
    {
        var root = Path.Combine(_paths.SegmentDir, "preview");
        try { if (Directory.Exists(root)) Directory.Delete(root, true); } catch (Exception ex) { _log.LogDebug(ex, "[PreviewTranscode] boot purge failed"); }
    }

    private async Task KillAsync(int channelId)
    {
        if (!_sessions.TryRemove(channelId, out var s)) return;
        try { if (!SafeHasExited(s.Ff)) s.Ff.Kill(true); } catch { }
        try { s.Ff.Dispose(); } catch { }
        try { s.Proxy?.Dispose(); } catch { }
        if (s.Lease is not null)
            try { await _tuner.ReleaseAsync(s.Lease, CancellationToken.None); }
            catch (Exception ex) { _log.LogWarning(ex, "[PreviewTranscode] lease release failed for channel {Id}", channelId); }
        try { if (Directory.Exists(s.Dir)) Directory.Delete(s.Dir, true); } catch { }
        _log.LogInformation("[PreviewTranscode] session for channel {Id} reclaimed", channelId);
    }

    private static bool SafeHasExited(Process p) { try { return p.HasExited; } catch { return true; } }

    public async ValueTask DisposeAsync()
    {
        foreach (var id in _sessions.Keys.ToList()) await KillAsync(id);
    }

    /// <summary>
    /// ffmpeg talks only to this loopback HTTP server. Provider fetches use SocketsHttpHandler (same as the
    /// MPEG-TS preview proxy), which these CDNs accept; ffmpeg's OpenSSL client hello is often rejected
    /// with tlsv1 alert internal error.
    /// </summary>
    internal sealed class UpstreamProxy : IDisposable
    {
        private static readonly Regex UriAttr = new(@"URI=""([^""]+)""", RegexOptions.IgnoreCase | RegexOptions.Compiled);
        private readonly IHttpClientFactory _http;
        private readonly string _origin;
        private readonly string _ua;
        private readonly ILogger _log;
        private HttpListener? _listener;
        private CancellationTokenSource? _cts;
        public string InputUrl { get; private set; } = "";

        public UpstreamProxy(IHttpClientFactory http, string origin, string? ua, ILogger log)
        {
            _http = http;
            _origin = origin;
            _ua = string.IsNullOrWhiteSpace(ua) ? XtreamClient.DefaultUserAgent : ua!;
            _log = log;
        }

        public void Start()
        {
            var bind = new TcpListener(IPAddress.Loopback, 0);
            bind.Start();
            var port = ((IPEndPoint)bind.LocalEndpoint).Port;
            bind.Stop();
            _listener = new HttpListener();
            _listener.Prefixes.Add($"http://127.0.0.1:{port}/");
            _listener.Start();
            InputUrl = $"http://127.0.0.1:{port}/in";
            _cts = new CancellationTokenSource();
            _ = Task.Run(() => AcceptLoop(_cts.Token));
        }

        private async Task AcceptLoop(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested && _listener is { IsListening: true })
            {
                HttpListenerContext ctx;
                try { ctx = await _listener.GetContextAsync(); }
                catch { break; }
                _ = Handle(ctx, ct);
            }
        }

        private async Task Handle(HttpListenerContext ctx, CancellationToken ct)
        {
            try
            {
                var path = ctx.Request.Url?.AbsolutePath ?? "/";
                string upstream;
                Uri baseUri;
                if (path.Equals("/in", StringComparison.OrdinalIgnoreCase))
                {
                    upstream = _origin;
                    baseUri = new Uri(_origin);
                }
                else if (path.Equals("/p", StringComparison.OrdinalIgnoreCase))
                {
                    var u = ctx.Request.QueryString["u"];
                    if (string.IsNullOrEmpty(u)) { ctx.Response.StatusCode = 400; return; }
                    upstream = u;
                    baseUri = new Uri(upstream);
                }
                else { ctx.Response.StatusCode = 404; return; }

                // Playlist CDNs invent hosts like sanc-12.example.com that are NXDOMAIN; same site as the
                // Xtream host still answers on the original hostname.
                upstream = AlignHost(upstream);
                baseUri = new Uri(upstream);

                var client = _http.CreateClient("preview");
                using var resp = await OpenUpstreamAsync(client, upstream, ct);
                if (resp.RequestMessage?.RequestUri is { } used)
                    baseUri = used;
                if (!resp.IsSuccessStatusCode)
                {
                    _log.LogWarning("[PreviewTranscode] provider answered {Status} for {Host}", (int)resp.StatusCode, baseUri.Host);
                    ctx.Response.StatusCode = (int)resp.StatusCode;
                    return;
                }
                var ctype = resp.Content.Headers.ContentType?.MediaType ?? "";
                await using var src = await resp.Content.ReadAsStreamAsync(ct);
                var peek = new byte[4096];
                var n = await src.ReadAsync(peek.AsMemory(0, peek.Length), ct);
                var playlist = LooksLikeHls(peek, n)
                    || ctype.Contains("mpegurl", StringComparison.OrdinalIgnoreCase)
                    || ctype.Contains("m3u8", StringComparison.OrdinalIgnoreCase);
                if (playlist)
                {
                    using var ms = new MemoryStream();
                    await ms.WriteAsync(peek.AsMemory(0, n), ct);
                    await src.CopyToAsync(ms, ct);
                    var text = Encoding.UTF8.GetString(ms.ToArray());
                    var prefix = $"http://127.0.0.1:{new Uri(InputUrl).Port}";
                    var rewritten = Rewrite(text, baseUri, prefix);
                    var bytes = Encoding.UTF8.GetBytes(rewritten);
                    ctx.Response.StatusCode = 200;
                    ctx.Response.ContentType = "application/vnd.apple.mpegurl";
                    ctx.Response.ContentLength64 = bytes.Length;
                    await ctx.Response.OutputStream.WriteAsync(bytes, ct);
                    return;
                }
                ctx.Response.StatusCode = 200;
                ctx.Response.ContentType = string.IsNullOrEmpty(ctype) ? "video/mp2t" : ctype;
                await ctx.Response.OutputStream.WriteAsync(peek.AsMemory(0, n), ct);
                await src.CopyToAsync(ctx.Response.OutputStream, ct);
            }
            catch (Exception ex)
            {
                _log.LogWarning("[PreviewTranscode] upstream proxy failed: {Chain}", Flatten(ex));
                try { ctx.Response.StatusCode = 502; } catch { }
            }
            finally
            {
                try { ctx.Response.OutputStream.Close(); } catch { }
                try { ctx.Response.Close(); } catch { }
            }
        }

        private async Task<HttpResponseMessage> OpenUpstreamAsync(HttpClient client, string upstream, CancellationToken ct)
        {
            try
            {
                return await SendAsync(client, upstream, ct);
            }
            catch (Exception ex) when (IsSslFailure(ex) && upstream.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
            {
                var httpUrl = ToHttp(upstream);
                _log.LogInformation("[PreviewTranscode] HTTPS handshake failed for {Host}; retrying HTTP", new Uri(upstream).Host);
                return await SendAsync(client, httpUrl, ct);
            }
        }

        private async Task<HttpResponseMessage> SendAsync(HttpClient client, string url, CancellationToken ct)
        {
            var req = new HttpRequestMessage(HttpMethod.Get, url)
            {
                Version = HttpVersion.Version11,
                VersionPolicy = HttpVersionPolicy.RequestVersionOrLower,
            };
            req.Headers.TryAddWithoutValidation("User-Agent", _ua);
            return await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);
        }

        private string AlignHost(string url)
        {
            if (!Uri.TryCreate(url, UriKind.Absolute, out var dest)) return url;
            if (!Uri.TryCreate(_origin, UriKind.Absolute, out var origin)) return url;
            if (string.Equals(dest.Host, origin.Host, StringComparison.OrdinalIgnoreCase)) return url;
            if (!SharesRegistrableDomain(dest.Host, origin.Host)) return url;
            var b = new UriBuilder(dest) { Host = origin.Host };
            if (origin.IsDefaultPort || origin.Port is 80 or 443)
                b.Port = dest.Port is 80 or 443 ? -1 : dest.Port;
            else
                b.Port = origin.Port;
            return b.Uri.ToString();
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

        private static string ToHttp(string httpsUrl)
        {
            var u = new Uri(httpsUrl);
            var b = new UriBuilder(u) { Scheme = "http" };
            if (u.IsDefaultPort || u.Port == 443) b.Port = 80;
            return b.Uri.ToString();
        }

        private static bool IsSslFailure(Exception ex)
        {
            for (var e = ex; e != null; e = e.InnerException)
            {
                if (e is AuthenticationException) return true;
                if (e.Message.Contains("SSL", StringComparison.OrdinalIgnoreCase)) return true;
                if (e.Message.Contains("TLS", StringComparison.OrdinalIgnoreCase)) return true;
            }
            return false;
        }

        private static string Flatten(Exception ex)
        {
            var parts = new List<string>();
            for (var e = ex; e != null; e = e.InnerException)
                parts.Add($"{e.GetType().Name}: {RedactUrl(e.Message)}");
            return string.Join(" => ", parts);
        }

        private static string RedactUrl(string s) => Regex.Replace(s, @"https?://\S+", "[url]");

        private static bool LooksLikeHls(byte[] buf, int n)
        {
            var i = 0;
            if (n >= 3 && buf[0] == 0xEF && buf[1] == 0xBB && buf[2] == 0xBF) i = 3;
            while (i < n && buf[i] is 0x09 or 0x0A or 0x0D or 0x20) i++;
            return n - i >= 7 && buf[i] == (byte)'#' && buf[i + 1] == (byte)'E' && buf[i + 2] == (byte)'X' && buf[i + 3] == (byte)'T';
        }

        private string Rewrite(string body, Uri playlist, string prefix)
        {
            var sb = new StringBuilder();
            foreach (var raw in body.Split('\n'))
            {
                var line = raw.TrimEnd('\r');
                if (line.Length == 0) { sb.AppendLine(); continue; }
                if (line[0] == '#')
                {
                    sb.AppendLine(UriAttr.Replace(line, m =>
                    {
                        if (!Uri.TryCreate(playlist, m.Groups[1].Value, out var abs)) return m.Value;
                        return $"URI=\"{prefix}/p?u={Uri.EscapeDataString(AlignHost(abs.AbsoluteUri))}\"";
                    }));
                    continue;
                }
                if (!Uri.TryCreate(playlist, line, out var dest)) { sb.AppendLine(line); continue; }
                sb.AppendLine($"{prefix}/p?u={Uri.EscapeDataString(AlignHost(dest.AbsoluteUri))}");
            }
            return sb.ToString();
        }

        public void Dispose()
        {
            try { _cts?.Cancel(); } catch { }
            try { _listener?.Stop(); } catch { }
            try { _listener?.Close(); } catch { }
            try { _cts?.Dispose(); } catch { }
        }
    }
}

/// <summary>Purges orphan session dirs on boot, periodically reclaims idle sessions (live-preview transcodes,
/// library playback, in-progress recording previews), and tears everything down on graceful shutdown so no
/// ffmpeg process / stream slot / temp dir is left behind.</summary>
public sealed class PreviewSweeper : BackgroundService
{
    private readonly PreviewTranscodeManager _mgr;
    private readonly DVarr.Services.Media.LibraryPlaybackManager _playback;
    private readonly RecordingPreviewManager _recPreview;
    public PreviewSweeper(PreviewTranscodeManager mgr, DVarr.Services.Media.LibraryPlaybackManager playback, RecordingPreviewManager recPreview)
    { _mgr = mgr; _playback = playback; _recPreview = recPreview; }
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // No sessions exist at boot → any leftover session dirs are stale scratch from a previous run.
        _mgr.PurgeOrphanDirs();
        _playback.PurgeOrphanDirs();
        _recPreview.PurgeOrphanDirs();
        while (!stoppingToken.IsCancellationRequested)
        {
            try { await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken); } catch { break; }
            try { await _mgr.SweepAsync(); } catch { }
            try { await _playback.SweepAsync(); } catch { }
            try { await _recPreview.SweepAsync(); } catch { }
        }
    }
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        // Kill all ffmpeg + release leases while DI is still alive.
        try { await _mgr.DisposeAsync(); } catch { }
        try { await _playback.DisposeAsync(); } catch { }
        try { await _recPreview.DisposeAsync(); } catch { }
        await base.StopAsync(cancellationToken);
    }
}
