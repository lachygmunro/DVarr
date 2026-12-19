using System.Collections.Concurrent;
using DVarr.Data;
using DVarr.Data.Entities;
using DVarr.Infrastructure;
using Microsoft.EntityFrameworkCore;

namespace DVarr.Services.Tuner;

/// <summary>
/// Enforces the provider's hard rule: ONE concurrent stream per credential (docs/07).
/// Each source has a single in-memory slot (SemaphoreSlim(1,1)); a recording, live view,
/// probe, or relay all consume that one slot. The TunerLease table mirrors the slot for
/// observability. In-memory occupancy is the acquire/release source of truth; boot and the
/// runtime watchdog reclaim Active rows / slots whose owner is gone. Singleton.
/// </summary>
public sealed class TunerLeaseManager
{
    private readonly ConcurrentDictionary<int, SemaphoreSlim> _slots = new();
    private readonly ConcurrentDictionary<int, TunerLease> _held = new();
    private readonly ConcurrentDictionary<int, string> _owners = new();
    private readonly IServiceScopeFactory _scopes;
    private readonly DbWriteGate _gate;
    private readonly ILogger<TunerLeaseManager> _log;

    public TunerLeaseManager(IServiceScopeFactory scopes, DbWriteGate gate, ILogger<TunerLeaseManager> log)
    {
        _scopes = scopes;
        _gate = gate;
        _log = log;
    }

    private SemaphoreSlim SlotFor(int sourceId) => _slots.GetOrAdd(sourceId, _ => new SemaphoreSlim(1, 1));

    /// <summary>True if the credential's single slot is currently free.</summary>
    public bool IsFree(int sourceId) => SlotFor(sourceId).CurrentCount > 0;

    public int BusyCredentialCount => _slots.Values.Count(s => s.CurrentCount == 0);

    public IReadOnlyCollection<TunerLease> HeldLeases => _held.Values.ToArray();

    public void RegisterOwner(int leaseId, string kind) => _owners[leaseId] = kind;
    public void UnregisterOwner(int leaseId) => _owners.TryRemove(leaseId, out _);
    public bool HasOwner(int leaseId) => _owners.ContainsKey(leaseId);

    /// <summary>Try to take the credential's one slot. Returns the lease, or null if busy.</summary>
    public async Task<TunerLease?> TryAcquireAsync(int sourceId, LeasePurpose purpose,
        int? recordingId, int? channelId, int? streamId, CancellationToken ct = default)
    {
        var slot = SlotFor(sourceId);
        if (!await slot.WaitAsync(0, ct)) return null;

        TunerLease? lease = null;
        try
        {
            lease = new()
            {
                SourceId = sourceId,
                Purpose = purpose,
                RecordingId = recordingId,
                ChannelId = channelId,
                StreamId = streamId,
                AcquiredAtUtc = EpochTime.Now(),
                LastHeartbeatUtc = EpochTime.Now(),
                State = LeaseState.Active,
            };
            await _gate.WriteAsync(async () =>
            {
                using var scope = _scopes.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<DVarrDbContext>();
                db.TunerLeases.Add(lease);
                await db.SaveChangesAsync(ct);
                // Still inside the write gate so a concurrent orphan pass cannot see an Active row
                // that is not yet in _held (that would mark a live lease Orphaned).
                _held[lease.Id] = lease;
            }, ct);
            _log.LogInformation("[Tuner] Acquired slot on source {Src} for {Purpose} (rec {Rec})", sourceId, purpose, recordingId);
            return lease;
        }
        catch
        {
            if (lease is { Id: > 0 }) _held.TryRemove(lease.Id, out _);
            slot.Release();
            throw;
        }
    }

    public async Task ReleaseAsync(TunerLease lease, CancellationToken ct = default)
    {
        // Exactly-once per lease: a second release must NOT touch the semaphore, or it would free a slot another
        // session just acquired (breaking one-stream-per-credential). Gate the whole method on an atomic flag.
        if (Interlocked.Exchange(ref lease.ReleasedFlag, 1) != 0) return;
        try
        {
            await _gate.WriteAsync(async () =>
            {
                using var scope = _scopes.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<DVarrDbContext>();
                var row = await db.TunerLeases.FindAsync(new object?[] { lease.Id }, ct);
                if (row is { State: LeaseState.Active })
                {
                    row.State = LeaseState.Released;
                    await db.SaveChangesAsync(ct);
                }
            }, ct);
        }
        finally
        {
            // Drop bookkeeping and the semaphore together so nothing can treat "not in _held" as
            // permission to Release() a slot this lease still occupies (ReleasedFlag skips reclaim).
            _held.TryRemove(lease.Id, out _);
            _owners.TryRemove(lease.Id, out _);
            if (_slots.TryGetValue(lease.SourceId, out var slot))
                try { slot.Release(); } catch (SemaphoreFullException) { }
            _log.LogInformation("[Tuner] Released slot on source {Src} (lease {Id})", lease.SourceId, lease.Id);
        }
    }

    public async Task HeartbeatAsync(int leaseId, long bytesWritten, CancellationToken ct = default)
    {
        if (_held.TryGetValue(leaseId, out var live))
            live.LastHeartbeatUtc = EpochTime.Now();
        await _gate.WriteAsync(async () =>
        {
            using var scope = _scopes.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<DVarrDbContext>();
            var row = await db.TunerLeases.FindAsync(new object?[] { leaseId }, ct);
            if (row is { State: LeaseState.Active })
            {
                row.LastHeartbeatUtc = EpochTime.Now();
                row.BytesWritten = bytesWritten;
                await db.SaveChangesAsync(ct);
            }
        }, ct);
    }

    /// <summary>
    /// Release in-memory leases whose owner is gone, and mark leftover DB Active rows Orphaned without
    /// touching the semaphore (those rows are not in _held). Returns how many in-memory leases were freed.
    /// </summary>
    public async Task<int> ReclaimOrphansAsync(Func<TunerLease, bool> isOwned, int? sourceId = null, CancellationToken ct = default)
    {
        var freed = 0;
        foreach (var lease in _held.Values.ToArray())
        {
            if (sourceId is { } sid && lease.SourceId != sid) continue;
            if (lease.ReleasedFlag != 0) continue;
            if (isOwned(lease)) continue;
            _log.LogWarning("[Tuner] Reclaiming orphan lease {Id} on source {Src} ({Purpose}, rec {Rec})",
                lease.Id, lease.SourceId, lease.Purpose, lease.RecordingId);
            await ReleaseAsync(lease, ct);
            freed++;
        }

        // Snapshot _held inside the same write gate as the query so we cannot orphan a row whose
        // acquire just committed and registered in _held on this gate.
        await _gate.WriteAsync(async () =>
        {
            using var scope = _scopes.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<DVarrDbContext>();
            var heldIds = _held.Keys.ToHashSet();
            var q = db.TunerLeases.Where(l => l.State == LeaseState.Active);
            if (sourceId is { } sid) q = q.Where(l => l.SourceId == sid);
            var stale = await q.ToListAsync(ct);
            var extra = stale.Where(l => !heldIds.Contains(l.Id)).ToList();
            foreach (var l in extra) l.State = LeaseState.Orphaned;
            if (extra.Count > 0)
            {
                await db.SaveChangesAsync(ct);
                _log.LogWarning("[Tuner] Marked {N} DB Active lease(s) Orphaned (no in-memory holder)", extra.Count);
            }
        }, ct);

        // Never slot.Release() without the TunerLease that Wait()'d it — that races acquire/release
        // and can give two sessions the same login. A semaphore taken with no lease object stays
        // held until process restart (the pre-watchdog behaviour for that crash window).
        return freed;
    }

    /// <summary>
    /// On boot the process holds no real streams, so any Active lease is stale: mark it
    /// Orphaned and start with all slots free (docs/05 §3.4 lease reconciliation).
    /// </summary>
    public async Task ReconcileOnBootAsync(CancellationToken ct = default)
    {
        await _gate.WriteAsync(async () =>
        {
            using var scope = _scopes.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<DVarrDbContext>();
            var stale = await db.TunerLeases.Where(l => l.State == LeaseState.Active).ToListAsync(ct);
            foreach (var l in stale) l.State = LeaseState.Orphaned;
            if (stale.Count > 0) await db.SaveChangesAsync(ct);
            if (stale.Count > 0) _log.LogWarning("[Tuner] Reconciled {N} stale active lease(s) on boot", stale.Count);
        }, ct);
        // NOTE: do NOT clear _slots here. It is a fresh ConcurrentDictionary at process start, populated ONLY by live
        // TryAcquireAsync calls — clearing it would discard a slot a preview/recording already acquired during the
        // boot window (the HTTP server serves before this runs), making the credential wrongly report free and
        // allowing a SECOND concurrent stream on one login. The DB reconciliation above is the only boot work needed.
    }
}
