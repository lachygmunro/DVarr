using DVarr.Data;
using DVarr.Data.Entities;
using DVarr.Services.Ingest;
using DVarr.Services.Tuner;
using Microsoft.AspNetCore.Http.Features;

namespace DVarr.Api;

/// <summary>
/// Live in-browser preview. Unlike the M3U export proxy (which 302-redirects, exposing the provider URL to the
/// follower), this STREAMS the provider .ts through DVarr so credentials never reach the browser — mpegts.js on
/// the client consumes it directly. A preview consumes the credential's ONE stream slot, so it leases like a
/// recording and returns 409 when the slot is busy; the lease is held for the life of the HTTP connection and
/// released when the player closes (fetch abort) or a safety cap elapses, so a forgotten tab can't hold the slot.
/// </summary>
public static class PreviewEndpoints
{
    public static void MapPreviewApi(this WebApplication app)
    {
        app.MapGet("/api/preview/{channelId:int}.ts", async (int channelId, HttpContext ctx,
            DVarrDbContext db, XtreamClient xtream, TunerLeaseManager tuner,
            DVarr.Services.Recording.PreviewTranscodeManager previewMgr, IHttpClientFactory httpFactory, ILoggerFactory lf) =>
        {
            var log = lf.CreateLogger("Preview");
            var ch = await db.Channels.FindAsync(channelId);
            if (ch is null) { ctx.Response.StatusCode = 404; return; }
            var src = await db.Sources.FindAsync(ch.SourceId);
            if (src is null) { ctx.Response.StatusCode = 404; return; }
            // Off-limits guard: never stream from a disabled source.
            if (!src.Enabled) { ctx.Response.StatusCode = 403; await ctx.Response.WriteAsJsonAsync(new { error = "source_disabled", message = $"{src.Label} is disabled (off-limits)." }); return; }

            // This endpoint proxies RAW MPEG-TS bytes to mpegts.js. An HLS-effective source would hand back an
            // .m3u8 PLAYLIST here — text the player can't parse, whose segment URIs embed the provider credentials
            // this proxy exists to hide. Refuse with 409 so the client falls back to the server transcode (whose
            // ffmpeg input handles HLS natively).
            if (string.IsNullOrWhiteSpace(ch.DirectUrl) && XtreamClient.EffectiveStreamExt(src) == "m3u8")
            {
                // 415, NOT 409: the client maps 409 to "this source's single stream is busy" and stops, which left
                // HLS sources with a wrong message and no preview at all. 415 means "not available in this
                // representation" and is the client's signal to go straight to the transcoded variant.
                ctx.Response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
                await ctx.Response.WriteAsJsonAsync(new { error = "hls_source", message = "this source streams HLS — use the transcoded preview" });
                return;
            }
            var directUrl = ch.DirectUrl;
            var upstreamUrl = !string.IsNullOrWhiteSpace(directUrl) ? directUrl! : xtream.StreamTsUrl(src, ch.StreamId);
            var needsLease = string.IsNullOrWhiteSpace(directUrl); // a provider stream uses the 1 slot; a DirectUrl/test channel does not

            TunerLease? lease = null;
            // Primary release is the client closing the connection (RequestAborted). Idle (no bytes for 5 min) and
            // the 3h cap are backstops so a half-open proxy or forgotten tab can't pin the credential's slot.
            using var capCts = CancellationTokenSource.CreateLinkedTokenSource(ctx.RequestAborted);
            capCts.CancelAfter(TimeSpan.FromHours(3));
            var ct = capCts.Token;
            if (needsLease)
            {
                // Take over an existing live preview on this login (mpegts reconnect, leftover HLS ffmpeg,
                // or Watch on another channel). A recording still wins — that stays 409.
                previewMgr.AttachMpegts(src.Id, capCts);
                await previewMgr.StopHlsForSourceAsync(src.Id);
                for (var i = 0; i < 8 && lease is null; i++)
                {
                    lease = await tuner.TryAcquireAsync(src.Id, LeasePurpose.Live, null, ch.Id, ch.StreamId, ct);
                    if (lease is null) { try { await Task.Delay(250, ct); } catch { } }
                }
                if (lease is null)
                {
                    previewMgr.DetachMpegts(src.Id, capCts);
                    ctx.Response.StatusCode = 409;
                    await ctx.Response.WriteAsJsonAsync(new
                    {
                        error = "stream_busy",
                        message = $"{src.Label}'s single stream is in use (a recording or another preview). Close it and try again.",
                    });
                    return;
                }
                tuner.RegisterOwner(lease.Id, "preview-mpegts");
            }

            var client = httpFactory.CreateClient("preview");
            try
            {
                using var req = new HttpRequestMessage(HttpMethod.Get, upstreamUrl);
                // Always send a player UA (issue #8): a blank Source.UserAgent must fall back to the same VLC UA the
                // recorder and discovery use — providers routinely 4xx a request with no recognisable player UA, which
                // made preview the ONLY provider call that failed while ingest and recording worked.
                req.Headers.TryAddWithoutValidation("User-Agent",
                    string.IsNullOrWhiteSpace(src.UserAgent) ? XtreamClient.DefaultUserAgent : src.UserAgent);
                using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);
                if (!resp.IsSuccessStatusCode)
                {
                    // Pass the provider's real status through (clamped to an error class) so the player surfaces
                    // e.g. [403] instead of a generic 502 the UI can't explain.
                    var status = (int)resp.StatusCode;
                    ctx.Response.StatusCode = status >= 400 ? status : 502;
                    // Never log the upstream URL — it carries the provider login (audit LOG-01).
                    log.LogInformation("[Preview] upstream {Status} for channel {Id}", status, channelId);
                    await ctx.Response.WriteAsJsonAsync(new { error = "upstream", status });
                    return;
                }

                // Commit the 200 only after the FIRST bytes actually arrive (audit PREVIEW-01): a provider that
                // accepts the request but dies before sending data previously produced an empty 200 the player
                // can't tell from a valid-but-silent stream. While no byte has been written we can still answer
                // with a real error status.
                await using var upstream = await resp.Content.ReadAsStreamAsync(ct);
                var first = new byte[64 * 1024];
                var n = await upstream.ReadAsync(first.AsMemory(0, first.Length), ct);
                if (n <= 0)
                {
                    ctx.Response.StatusCode = 502;
                    log.LogInformation("[Preview] upstream closed before sending any data for channel {Id}", channelId);
                    await ctx.Response.WriteAsJsonAsync(new { error = "upstream", message = "the provider accepted the request but closed the stream before sending any data" });
                    return;
                }

                // mpegts.js throws a generic "Exception" (no HTTP status) if we 200 a playlist or JSON as video/mp2t.
                // 415 sends the client to the transcoded preview, which can ingest HLS natively.
                if (LooksLikeHls(first, n))
                {
                    ctx.Response.StatusCode = StatusCodes.Status415UnsupportedMediaType;
                    await ctx.Response.WriteAsJsonAsync(new { error = "hls_source", message = "this source streams HLS — use the transcoded preview" });
                    return;
                }
                if (LooksLikeTextError(first, n))
                {
                    ctx.Response.StatusCode = 502;
                    log.LogInformation("[Preview] upstream sent a text/JSON error instead of MPEG-TS for channel {Id}", channelId);
                    await ctx.Response.WriteAsJsonAsync(new { error = "upstream", message = "the provider did not return a video stream" });
                    return;
                }

                ctx.Response.StatusCode = 200;
                ctx.Response.Headers.ContentType = "video/mp2t";
                ctx.Response.Headers.CacheControl = "no-store";
                ctx.Response.Headers.Append("X-Accel-Buffering", "no"); // don't let any reverse proxy buffer a live stream
                ctx.Features.Get<IHttpResponseBodyFeature>()?.DisableBuffering();

                await ctx.Response.Body.WriteAsync(first.AsMemory(0, n), ct);

                // Idle timeout applies only to the PROVIDER read. A slow/paused browser WriteAsync must not
                // drop the slot — that still ends with RequestAborted or the 3h cap.
                var buf = new byte[64 * 1024];
                using var idleCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                while (true)
                {
                    idleCts.CancelAfter(TimeSpan.FromMinutes(5));
                    var n2 = await upstream.ReadAsync(buf.AsMemory(0, buf.Length), idleCts.Token);
                    if (n2 <= 0) break;
                    await ctx.Response.Body.WriteAsync(buf.AsMemory(0, n2), ct);
                }
            }
            catch (OperationCanceledException) { /* client closed the player, idle timeout, or the safety cap elapsed */ }
            catch (Exception ex)
            {
                log.LogDebug(ex, "[Preview] stream error for channel {Id}", channelId);
                // Mid-stream upstream failure after the 200 committed: ABORT the connection so the player sees a
                // network error and can react, instead of a clean end-of-stream that looks like the feed finished.
                try { ctx.Abort(); } catch { }
            }
            finally
            {
                previewMgr.DetachMpegts(src.Id, capCts);
                if (lease is not null)
                    await tuner.ReleaseAsync(lease, CancellationToken.None);
            }
        });

        // ---- HLS transcode fallback (for HEVC/AC-3/etc. the browser can't decode directly) ----
        app.MapGet("/api/preview/{channelId:int}/hls/index.m3u8", async (int channelId, HttpContext ctx, DVarr.Services.Recording.PreviewTranscodeManager mgr) =>
        {
            var r = await mgr.EnsureAsync(channelId, ctx.RequestAborted);
            switch (r.Status)
            {
                case DVarr.Services.Recording.PreviewStatus.Ok:
                    var m3u8 = await File.ReadAllTextAsync(r.PlaylistPath!, ctx.RequestAborted);
                    return Results.Text(m3u8, "application/vnd.apple.mpegurl");
                case DVarr.Services.Recording.PreviewStatus.Busy:
                    return Results.Json(new { error = "stream_busy", message = "This credential's single stream is in use." }, statusCode: 409);
                case DVarr.Services.Recording.PreviewStatus.Disabled:
                    return Results.Json(new { error = "source_disabled" }, statusCode: 403);
                case DVarr.Services.Recording.PreviewStatus.NotFound:
                    return Results.NotFound();
                default:
                    return Results.Json(new { error = "transcode_failed", message = "Could not start the transcode (channel offline?)." }, statusCode: 502);
            }
        });

        // Segments (and playlist re-reads) for the transcode session. Path-guarded inside the manager.
        app.MapGet("/api/preview/{channelId:int}/hls/{seg}", (int channelId, string seg, DVarr.Services.Recording.PreviewTranscodeManager mgr) =>
        {
            var path = mgr.GetFilePath(channelId, seg);
            if (path is null) return Results.NotFound();
            var ctype = seg.EndsWith(".m3u8", StringComparison.OrdinalIgnoreCase) ? "application/vnd.apple.mpegurl" : "video/mp2t";
            return Results.File(path, ctype);
        });
    }

    private static bool LooksLikeHls(byte[] buf, int n)
    {
        var i = SkipUtf8BomAndWs(buf, n);
        if (n - i < 7) return false;
        // #EXTM3U / #EXTINF
        return buf[i] == (byte)'#' && buf[i + 1] == (byte)'E' && buf[i + 2] == (byte)'X' && buf[i + 3] == (byte)'T';
    }

    private static bool LooksLikeTextError(byte[] buf, int n)
    {
        var i = SkipUtf8BomAndWs(buf, n);
        if (i >= n) return false;
        var c = buf[i];
        return c is (byte)'{' or (byte)'[' or (byte)'<' ; // JSON or HTML error page
    }

    private static int SkipUtf8BomAndWs(byte[] buf, int n)
    {
        var i = 0;
        if (n >= 3 && buf[0] == 0xEF && buf[1] == 0xBB && buf[2] == 0xBF) i = 3;
        while (i < n && buf[i] is 0x09 or 0x0A or 0x0D or 0x20) i++;
        return i;
    }
}
