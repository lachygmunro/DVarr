using DVarr.Data;
using DVarr.Data.Entities;
using DVarr.Services.Recording;

namespace DVarr.Services.Tuner;

/// <summary>
/// Periodically reclaims tuner slots whose owner is gone: a preview HTTP connection that never aborted, a
/// transcode ffmpeg that died without KillAsync, or a DB Active row left behind when Release's write failed.
/// Live recordings (an active supervisor) and live preview sessions are left alone.
/// </summary>
public sealed class TunerLeaseWatchdog : BackgroundService
{
    private readonly TunerLeaseManager _tuner;
    private readonly RecorderService _recorder;
    private readonly PreviewTranscodeManager _preview;
    private readonly ILogger<TunerLeaseWatchdog> _log;

    public TunerLeaseWatchdog(TunerLeaseManager tuner, RecorderService recorder, PreviewTranscodeManager preview,
        ILogger<TunerLeaseWatchdog> log)
    {
        _tuner = tuner;
        _recorder = recorder;
        _preview = preview;
        _log = log;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try { await Task.Delay(TimeSpan.FromSeconds(15), stoppingToken); }
            catch (OperationCanceledException) { break; }
            try
            {
                var n = await _tuner.ReclaimOrphansAsync(IsOwned, null, stoppingToken);
                if (n > 0) _log.LogWarning("[Tuner] Watchdog freed {N} orphaned stream slot(s)", n);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex) { _log.LogWarning(ex, "[Tuner] Watchdog reclaim failed"); }
        }
    }

    public bool IsOwned(TunerLease lease)
    {
        if (lease.Purpose == LeasePurpose.Recording && lease.RecordingId is { } rid)
            return _recorder.IsActive(rid) && !RecorderSupervisor.Finalizing.ContainsKey(rid);
        if (lease.Purpose == LeasePurpose.Live)
            return _preview.OwnsLease(lease.Id) || _tuner.HasOwner(lease.Id);
        if (lease.Purpose == LeasePurpose.Probe || lease.Purpose == LeasePurpose.Relay)
            return _tuner.HasOwner(lease.Id);
        return _tuner.HasOwner(lease.Id);
    }
}
