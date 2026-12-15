using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

namespace BTDB.Replication.EventLog;

/// <summary>The latest existing split. When it is sealed, the writable tail is its successor, which does not exist yet.</summary>
internal sealed record EventLogTail(ulong SplitId, string Version, byte[] Content, EventLogObject Object, EventLogOwner? Owner)
{
    public bool Sealed => Object.Seal != null;
    public ulong NextOffset => Object.NextOffset;
}

internal sealed record EventLogLocated(ReadOnlyMemory<byte> Content, EventLogObject Object);

/// <summary>Reads committed history from storage: tail discovery and frames from an offset. Sealed and merged objects
/// are immutable, so a located object is cached by key and version.</summary>
internal sealed class EventLogStorageReader(IEventLogStorage storage, string topic, int mergeLevels = 2)
{
    sealed class Listing
    {
        public readonly SortedList<ulong, EventLogObjectInfo> Splits = new();
        public readonly SortedList<ulong, EventLogObjectInfo>[] Merged;
        public Listing(int levels)
        {
            Merged = new SortedList<ulong, EventLogObjectInfo>[levels + 1];
            for (var i = 0; i < Merged.Length; i++) Merged[i] = new();
        }
    }

    readonly object _lock = new();
    Listing? _listing;
    readonly Dictionary<(string Key, string Version), EventLogLocated> _cache = new();
    readonly Queue<(string, string)> _cacheOrder = new();
    const int CacheEntries = 64;

    /// <summary>The cached listing, or a new one; Fresh says it was taken now.</summary>
    async ValueTask<(Listing Listing, bool Fresh)> ListAsync(bool refresh, CancellationToken cancellation)
    {
        lock (_lock)
            if (!refresh && _listing != null) return (_listing, false);
        var listing = new Listing(mergeLevels);
        await foreach (var info in storage.ListAsync(topic + "/", cancellation).ConfigureAwait(false))
        {
            if (!EventLogFormat.TryParseKey(topic, info.Key, out var level, out var number)) continue;
            if (level == 0) listing.Splits[number] = info;
            else if (level < listing.Merged.Length) listing.Merged[level][number] = info;
        }
        lock (_lock) _listing = listing;
        return (listing, true);
    }

    /// <summary>Find the latest split by listing and then following seals to successors that already exist.</summary>
    public async ValueTask<EventLogTail?> FindTailAsync(CancellationToken cancellation)
    {
        for (var attempt = 0; ; attempt++)
        {
            var (listing, _) = await ListAsync(true, cancellation).ConfigureAwait(false);
            if (listing.Splits.Count == 0)
            {
                for (var level = 1; level < listing.Merged.Length; level++)
                    if (listing.Merged[level].Count != 0)
                        throw new EventLogCorruptedException($"Topic '{topic}' has merged objects but no splits.");
                return null;
            }
            var id = listing.Splits.Keys[^1];
            EventLogTail? tail = null;
            while (true)
            {
                var blob = await storage.ReadAsync(EventLogFormat.SplitKey(topic, id), cancellation).ConfigureAwait(false);
                if (blob == null) break;
                var content = blob.Content.ToArray();
                var parsed = EventLogFormat.Parse(content, topic);
                if (parsed.SplitId != id) throw new EventLogCorruptedException($"Split {id} has a wrong header.");
                if (tail != null && parsed.FirstOffset != tail.NextOffset)
                    throw new EventLogCorruptedException($"Split {id} does not continue its predecessor.");
                tail = new(id, blob.Version, content, parsed, blob.Owner);
                if (!tail.Sealed) return tail;
                id++;
            }
            if (tail != null) return tail;
            if (attempt == 3) throw new EventLogCorruptedException($"The latest split of topic '{topic}' keeps disappearing.");
        }
    }

    async ValueTask<(EventLogLocated? Located, string? Version)> LoadAsync(string key, EventLogObjectInfo? info,
        CancellationToken cancellation)
    {
        if (info != null)
            lock (_lock)
                if (_cache.TryGetValue((key, info.Version), out var cached)) return (cached, info.Version);
        var blob = await storage.ReadAsync(key, cancellation).ConfigureAwait(false);
        if (blob == null) return (null, null);
        var located = new EventLogLocated(blob.Content, EventLogFormat.Parse(blob.Content.Span, topic));
        if (located.Object.IsSealed)
            lock (_lock)
                if (_cache.TryAdd((key, blob.Version), located))
                {
                    _cacheOrder.Enqueue((key, blob.Version));
                    if (_cacheOrder.Count > CacheEntries) _cache.Remove(_cacheOrder.Dequeue());
                }
        return (located, blob.Version);
    }

    /// <summary>The part of a merged object from the frame containing <paramref name="offset"/>, found through its
    /// header index, or null with the object's last split ID when the offset lies beyond it.</summary>
    async ValueTask<(EventLogLocated? Located, ulong LastSplitId)> LoadMergedAsync(EventLogObjectInfo info, ulong offset,
        CancellationToken cancellation)
    {
        lock (_lock)
            if (_cache.TryGetValue((info.Key, info.Version), out var cached))
                return offset < cached.Object.NextOffset ? (cached, cached.Object.LastSplitId) : (null, cached.Object.LastSplitId);
        var prefix = new byte[EventLogFormat.MergedFixedLength(topic)];
        await storage.ReadRangeAsync(info.Key, info.Version, 0, prefix, cancellation).ConfigureAwait(false);
        var merged = EventLogFormat.ParseMergedFixed(prefix, topic);
        // The prefix decides the walk below before the header checksum is read, so it must match the object's name.
        if (!EventLogFormat.TryParseKey(topic, info.Key, out var level, out var firstOffset) || merged.Level != level ||
            merged.FirstOffset != firstOffset)
            throw new EventLogCorruptedException($"Merged object '{info.Key}' does not match its name.");
        if (offset >= merged.FirstOffset + merged.RecordCount) return (null, merged.LastSplitId);
        if (offset == merged.FirstOffset)
            return ((await LoadAsync(info.Key, info, cancellation).ConfigureAwait(false)).Located
                    ?? throw new EventLogVersionChangedException(info.Key), merged.LastSplitId);
        var header = new byte[merged.HeaderLength];
        await storage.ReadRangeAsync(info.Key, info.Version, 0, header, cancellation).ConfigureAwait(false);
        var frameStart = EventLogFormat.MergedFrameStart(header, merged, offset);
        var range = new byte[info.Length - frameStart];
        await storage.ReadRangeAsync(info.Key, info.Version, frameStart, range, cancellation).ConfigureAwait(false);
        var firstFrameOffset = System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(range.AsSpan(5));
        var parsed = EventLogFormat.ParseMergedRange(range, merged, firstFrameOffset);
        return (new(range, parsed), merged.LastSplitId);
    }

    static int GreatestAtMost(IList<ulong> keys, ulong value)
    {
        int low = 0, high = keys.Count - 1, result = -1;
        while (low <= high)
        {
            var middle = (low + high) / 2;
            if (keys[middle] <= value)
            {
                result = middle;
                low = middle + 1;
            }
            else high = middle - 1;
        }
        return result;
    }

    async ValueTask<ulong> SplitFirstOffsetAsync(EventLogObjectInfo info, CancellationToken cancellation)
    {
        var header = new byte[EventLogFormat.SplitHeaderLength(topic)];
        var version = info.Version;
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await storage.ReadRangeAsync(info.Key, version, 0, header, cancellation).ConfigureAwait(false);
                break;
            }
            catch (EventLogVersionChangedException) when (attempt < 3)
            {
                // Appends, seals, owner changes and cleanup marks change a split's version but never its header, and a
                // late create on the name of a deleted split has the same one, as it continues the same history. So the
                // header of the current version is the one listed. A deleted split still throws, and a fresh listing
                // resolves it.
                var properties = await storage.GetPropertiesAsync(info.Key, cancellation).ConfigureAwait(false);
                if (properties == null) throw;
                version = properties.Version;
            }
        }

        return EventLogFormat.ParseSplitHeader(header, topic).FirstOffset;
    }

    /// <summary>The first retained offset: the lowest first offset of an object without a deletion mark. Retention marks
    /// every object below its cut, while merging marks only objects that an unmarked object covers, so without retention
    /// this is 0 and costs one listing and no read.</summary>
    public async ValueTask<ulong> FirstOffsetAsync(CancellationToken cancellation)
    {
        for (var attempt = 0; ; attempt++)
        {
            var (listing, _) = await ListAsync(true, cancellation).ConfigureAwait(false);
            ulong? first = null;
            for (var level = 1; level < listing.Merged.Length; level++)
                foreach (var (offset, info) in listing.Merged[level])
                    if (info.DeleteAfter == null)
                    {
                        if (first == null || offset < first) first = offset;
                        break;
                    }
            if (first == 0) return 0;
            EventLogObjectInfo? split = null;
            foreach (var (id, info) in listing.Splits)
                if (info.DeleteAfter == null)
                {
                    if (id == 1) return 0;
                    split = info;
                    break;
                }
            if (split == null) return first ?? 0;
            try
            {
                var offset = await SplitFirstOffsetAsync(split, cancellation).ConfigureAwait(false);
                return first is { } merged && merged < offset ? merged : offset;
            }
            catch (EventLogVersionChangedException) when (attempt < 3) { } // deleted since the listing
        }
    }

    /// <summary>The object containing <paramref name="offset"/>, preferring the highest merged level, or null when the
    /// offset is at or beyond the end of the existing history.</summary>
    public async ValueTask<EventLogLocated?> LocateAsync(ulong offset, CancellationToken cancellation)
    {
        Listing? newer = null;
        for (var attempt = 0; attempt < 4; attempt++)
        {
            try
            {
                var (listing, fresh) = newer != null ? (newer, true)
                    : await ListAsync(attempt > 0, cancellation).ConfigureAwait(false);
                newer = null;
                var result = await TryLocateAsync(listing, offset, fresh, cancellation).ConfigureAwait(false);
                if (result.Found != null || result.AtEnd) return result.Found;
                newer = result.Newer;
            }
            catch (EventLogVersionChangedException) { }
        }
        throw new EventLogOffsetNotAvailableException($"Offset {offset} of topic '{topic}' is not available.");
    }

    /// <summary>A missing split after the listing's last one is the end of history only in a listing taken now: merging
    /// may since have deleted splits that a cached listing never saw. A listing returns splits before merged objects, so
    /// it may show a merged object made after it listed the splits; history always continues after a merged object
    /// (Proofs/EventLogProofs/Merge.lean).
    /// <para>A split read after the listing may be a late create on the name of one that merging has deleted since, whose
    /// records are no history. It is history when it still has the listed version, as a listing that shows a late create
    /// also shows a merged object covering it, or when a listing taken after the read shows no later split
    /// (Proofs/EventLogProofs/LateCreate.lean). Otherwise Newer is that listing, to locate the offset again.</para></summary>
    async ValueTask<(EventLogLocated? Found, bool AtEnd, Listing? Newer)> TryLocateAsync(Listing listing, ulong offset,
        bool fresh, CancellationToken cancellation)
    {
        ulong afterSplit = 0;
        for (var level = listing.Merged.Length - 1; level >= 1; level--)
        {
            var merged = listing.Merged[level];
            var index = GreatestAtMost(merged.Keys, offset);
            if (index < 0) continue;
            var info = merged.Values[index];
            var (located, lastSplitId) = await LoadMergedAsync(info, offset, cancellation).ConfigureAwait(false);
            if (located != null) return (located, false, null);
            afterSplit = Math.Max(afterSplit, lastSplitId);
        }
        var splits = listing.Splits;
        int low = 0, high = splits.Count - 1, candidate = -1;
        while (low <= high && splits.Keys[low] <= afterSplit) low++;
        var first = low;
        while (low <= high)
        {
            var middle = (low + high) / 2;
            if (await SplitFirstOffsetAsync(splits.Values[middle], cancellation).ConfigureAwait(false) <= offset)
            {
                candidate = middle;
                low = middle + 1;
            }
            else high = middle - 1;
        }
        if (candidate < 0)
        {
            if (first < splits.Count) return (null, false, null);
            if (afterSplit == 0) return (null, fresh, null);
        }
        for (var id = candidate < 0 ? afterSplit + 1 : splits.Keys[candidate]; ; id++)
        {
            var info = splits.GetValueOrDefault(id);
            var (located, version) = await LoadAsync(EventLogFormat.SplitKey(topic, id), info, cancellation)
                .ConfigureAwait(false);
            if (located == null)
                return (null, fresh && id > afterSplit + 1 && (splits.Count == 0 || id > splits.Keys[^1]), null);
            if (version != info?.Version)
            {
                var (newer, _) = await ListAsync(true, cancellation).ConfigureAwait(false);
                if (newer.Splits.Count == 0 || newer.Splits.Keys[^1] != id) return (null, false, newer);
            }
            if (offset < located.Object.NextOffset) return (located, false, null);
            if (located.Object.Seal == null) return (null, offset == located.Object.NextOffset, null);
        }
    }

    /// <summary>Committed frames that contain offsets from <paramref name="from"/> up to the end of the existing
    /// history or to <paramref name="to"/>. The first frame may start before <paramref name="from"/>.</summary>
    public async IAsyncEnumerable<(ReadOnlyMemory<byte> Content, EventLogFrame Frame)> ReadFramesAsync(ulong from,
        ulong? to, [EnumeratorCancellation] CancellationToken cancellation)
    {
        var offset = from;
        while (to == null || offset < to)
        {
            var located = await LocateAsync(offset, cancellation).ConfigureAwait(false);
            if (located == null) yield break;
            var advanced = false;
            foreach (var frame in located.Object.Frames)
            {
                if (frame.NextOffset <= offset) continue;
                if (to != null && frame.FirstOffset >= to) yield break;
                yield return (located.Content, frame);
                offset = frame.NextOffset;
                advanced = true;
            }
            if (!advanced || located.Object is { Level: 0, Seal: null }) yield break;
        }
    }

    public async IAsyncEnumerable<EventLogRecord> ReadRecordsAsync(ulong from, ulong? to,
        [EnumeratorCancellation] CancellationToken cancellation)
    {
        await foreach (var (content, frame) in ReadFramesAsync(from, to, cancellation).ConfigureAwait(false))
        foreach (var record in EventLogFormat.Records(content, frame))
        {
            if (record.Offset < from) continue;
            if (to != null && record.Offset >= to) yield break;
            yield return record;
        }
    }
}
