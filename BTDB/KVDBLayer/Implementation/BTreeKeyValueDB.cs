using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using BTDB.Allocators;
using BTDB.BTreeLib;
using BTDB.Buffer;
using BTDB.Collections;
using BTDB.KVDBLayer.Implementation;
using BTDB.StreamLayer;

namespace BTDB.KVDBLayer;

public class BTreeKeyValueDB : IHaveSubDB, IKeyValueDBInternal
{
    readonly SemaphoreSlim? _replicationCompactionLock;
    internal bool IsReplication => _fileCollection is LazyFileCollectionWithFileInfos;
    uint _replicationKeyIndexTrlId, _replicationKeyIndexTrlOffset;
    bool _hasReplicationKeyIndex;

    /// <summary>The native position recovered by asynchronous replication open, before new local writes. Includes a
    /// published legacy-transition header. When the history ends inside an unfinished transaction, it is the published
    /// end of the last TRL; the rollback that open writes into its local successor lies beyond it.</summary>
    public TransactionLogPosition ReplicationRestoredPosition { get; private set; }

    IReadOnlySet<uint>? _replicationKeyIndexReferences;

    const int MaxValueSizeInlineInMemory = 7;
    const int EndOfIndexFileMarker = 0x1234DEAD;
    IRootNode _lastCommitted;
    bool _finishBatchAfterCurrentTransaction;
    // The active writer owns this mutable root; between writers it is parked here for reuse.
    // The immutable _lastCommitted root pins the recovery prefix until publication.
    volatile IRootNode? _batchRoot;
    bool _batchHasCommits;
    uint _batchEndFileId;
    uint _batchEndOffset;
    ulong _batchCommitUlong;
    ulong[] _batchUlongs = [];

    IRootNode? _listHead;

    // it is long only because Interlock.Read is just long capable, MaxValue means no preserving history
    long _preserveHistoryUpToCommitUlong;

    IRootNode? _nextRoot;
    BTreeKeyValueDBTransaction? _writingTransaction;
    // Set when a commit or rollback failed after it started writing to the transaction log; writing is then disabled
    Exception? _writeFailure;

    readonly Queue<(TaskCompletionSource<IKeyValueDBTransaction> Completion, bool InBatch)> _writeWaitingQueue = new();

    readonly object _writeLock = new();
    uint _fileIdWithTransactionLog;
    uint _fileIdWithPreviousTransactionLog;
    IFileCollectionFile? _fileWithTransactionLog;
    MemWriter _writerWithTransactionLog;
    static readonly byte[] MagicStartOfTransaction = "\u0003tR"u8.ToArray();
    readonly ITransactionLogSizeStrategy? _transactionLogSizeStrategy;
    long _maxTrLogFileSize;
    long _fileSplitSize;
    uint _hardTrLogFileSize;

    public long MaxTrLogFileSize
    {
        get => _maxTrLogFileSize;
        set
        {
            if (_transactionLogSizeStrategy != null)
                throw new InvalidOperationException("The transaction log size is controlled by its strategy.");
            _maxTrLogFileSize = value;
            _fileSplitSize = value;
        }
    }

    public bool AutoAdjustFileSize { get; set; }

    long IKeyValueDBInternal.FileSplitSize => _fileSplitSize;

    public IEnumerable<IKeyValueDBTransaction> Transactions()
    {
        foreach (var keyValuePair in _transactions)
        {
            if (!keyValuePair.Value.Disposed)
                yield return keyValuePair.Key;
        }
    }

    public ulong CompactorReadBytesPerSecondLimit { get; set; }
    public ulong CompactorWriteBytesPerSecondLimit { get; set; }

    readonly IOffHeapAllocator _allocator;
    readonly ICompressionStrategy _compression;
    readonly IKviCompressionStrategy _kviCompressionStrategy;
    readonly ICompactorScheduler? _compactorScheduler;

    readonly IFileCollectionWithFileInfos _fileCollection;
    readonly Dictionary<long, object> _subDBs = new();
    readonly bool _readOnly;
    readonly bool _requireExplicitTransactions;
    readonly bool _lenientOpen;
    readonly TransactionLogCapture? _transactionLogCapture;
    // Replication only: a capture exists only for replicated collections, which always use ReplicationCompactor.
    internal uint OldestRequiredTransactionLogFileId => _transactionLogCapture?.OldestRequiredFileId ?? 0;
    // No transaction starts any more; set when Dispose or DrainTransactionsAsync begins, so a reader cannot slip in.
    volatile bool _disposed;
    bool _rootReleased, _logClosed;
    uint? _missingSomeTrlFiles;

    public BTreeKeyValueDB(IFileCollection fileCollection)
        : this(fileCollection, new SnappyCompressionStrategy())
    {
    }

    public BTreeKeyValueDB(IFileCollection fileCollection, ICompressionStrategy compression,
        uint fileSplitSize = int.MaxValue)
        : this(fileCollection, compression, fileSplitSize, CompactorScheduler.Instance)
    {
    }

    public BTreeKeyValueDB(IFileCollection fileCollection, ICompressionStrategy compression, uint fileSplitSize,
        ICompactorScheduler? compactorScheduler)
        : this(new KeyValueDBOptions
        {
            Allocator = new MallocAllocator(),
            FileCollection = fileCollection,
            Compression = compression,
            FileSplitSize = fileSplitSize,
            CompactorScheduler = compactorScheduler
        })
    {
    }

    public BTreeKeyValueDB(KeyValueDBOptions options) : this(options, initialize: true)
    {
    }

    /// Open an already initialized IFileReplicatedCollection using lazy metadata and asynchronous prefetch.
    /// The caller must finish collection initialization before opening. Writable legacy open also publishes its transition header.
    /// Ordinary collections retain synchronous standalone opening, including historical open and history retention.
    public static async ValueTask<BTreeKeyValueDB> OpenAsync(KeyValueDBOptions options,
        CancellationToken cancellation = default)
    {
        cancellation.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(options);
        if (options.FileCollection is not IFileReplicatedCollection)
            return new BTreeKeyValueDB(options);
        if (options.OpenUpToCommitUlong.HasValue)
            throw new ArgumentException("OpenUpToCommitUlong requires a standalone file collection.", nameof(options));
        if (options.PreserveHistoryUpToCommitUlong.HasValue)
            throw new ArgumentException("PreserveHistoryUpToCommitUlong requires a standalone file collection.", nameof(options));
        var db = new BTreeKeyValueDB(options, initialize: false);
        try
        {
            await db.LoadInfoAboutFilesAsync(cancellation).ConfigureAwait(false);
            db.StartMaintenance();
            return db;
        }
        catch
        {
            // Failed open must release native roots without flushing or extending a downloaded TRL.
            db._lastCommitted.Dereference();
            db.FreeWaitingToDisposeUnsafe();
            db._disposed = true;
            throw;
        }
    }

    BTreeKeyValueDB(KeyValueDBOptions options, bool initialize)
    {
        if (options == null) throw new ArgumentNullException(nameof(options));
        if (initialize && options.FileCollection is IFileReplicatedCollection)
            throw new ArgumentException("IFileReplicatedCollection requires OpenAsync.", nameof(options));
        if (initialize && options.TransactionLogCapture != null)
            throw new ArgumentException("TransactionLogCapture requires IFileReplicatedCollection and OpenAsync.", nameof(options));
        if (options.FileCollection == null) throw new ArgumentNullException(nameof(options.FileCollection));
        if (options.FileSplitSize < 1024 || options.FileSplitSize > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(options.FileSplitSize), "Allowed range 1024 - 2G");
        // A replicated database (opened over IFileReplicatedCollection) that sizes its TRLs neither by a strategy nor by
        // its own FileSplitSize gets tiers by TRL ordinal; any other keeps rotating TRLs at FileSplitSize.
        _transactionLogSizeStrategy = options.TransactionLogSizeStrategy ??
                                      (!initialize && options.FileSplitSize == KeyValueDBOptions.DefaultFileSplitSize
                                          ? ReplicationTransactionLogSizeStrategy.Instance
                                          : null);
        Logger = options.Logger;
        _compactorScheduler = options.CompactorScheduler;
        _kviCompressionStrategy = options.KviCompressionStrategy ??
                                  throw new ArgumentNullException(nameof(options.KviCompressionStrategy));
        _maxTrLogFileSize = _fileSplitSize = options.FileSplitSize;
        AutoAdjustFileSize = options.AutoAdjustFileSize;
        _readOnly = options.ReadOnly;
        _requireExplicitTransactions = options.RequireExplicitTransactions;
        _lenientOpen = options.LenientOpen;
        _compression = options.Compression ?? throw new ArgumentNullException(nameof(options.Compression));
        DurableTransactions = false;
        _fileCollection = initialize
            ? new FileCollectionWithFileInfos(options.FileCollection)
            : new LazyFileCollectionWithFileInfos((IFileReplicatedCollection)options.FileCollection);
        if (!initialize)
        {
            _transactionLogCapture = options.TransactionLogCapture;
            _replicationCompactionLock = new SemaphoreSlim(1);
        }
        CompactorReadBytesPerSecondLimit = options.CompactorReadBytesPerSecondLimit ?? 0;
        CompactorWriteBytesPerSecondLimit = options.CompactorWriteBytesPerSecondLimit ?? 0;
        _allocator = options.Allocator ?? new MallocAllocator();
        _lastCommitted = BTreeImpl12.CreateEmptyRoot(_allocator);
        _lastCommitted.Commit();
        _listHead = _lastCommitted;
        _preserveHistoryUpToCommitUlong = (long)(options.PreserveHistoryUpToCommitUlong ?? ulong.MaxValue);
        if (initialize)
        {
            LoadInfoAboutFiles(options.OpenUpToCommitUlong);
            StartMaintenance();
        }
    }

    void StartMaintenance()
    {
        if (!_readOnly)
        {
            AdjustFileSize();
            _compactorScheduler?.AddCompactAction(this);
            _compactorScheduler?.AdviceRunning(this, true);
        }
    }

    void AdjustFileSize()
    {
        if (AutoAdjustFileSize)
        {
            var newFileSize = IsReplication
                ? ReplicationCompactor.CalculateIdealFileSplitSize(FileCollection)
                : Compactor.CalculateIdealFileSplitSize(FileCollection);
            if (newFileSize != _fileSplitSize)
            {
                Logger?.LogInfo("AutoAdjustFileSize: " + _fileSplitSize + " -> " + newFileSize);
                _fileSplitSize = newFileSize;
                if (_transactionLogSizeStrategy == null) _maxTrLogFileSize = newFileSize;
            }
        }
    }

    public ulong DistanceFromLastKeyIndex(IRootNodeInternal root)
    {
        return DistanceFromLastKeyIndex((IRootNode)root);
    }

    Span<KeyIndexInfo> IKeyValueDBInternal.BuildKeyIndexInfos()
    {
        return BuildKeyIndexInfos();
    }

    uint IKeyValueDBInternal.CalculatePreserveKeyIndexKeyFromKeyIndexInfos(ReadOnlySpan<KeyIndexInfo> keyIndexes)
    {
        return CalculatePreserveKeyIndexKeyFromKeyIndexInfos(keyIndexes);
    }

    public uint GetTrLogFileId(IRootNodeInternal root)
    {
        return ((IRootNode)root).TrLogFileId;
    }

    public void IterateRoot(IRootNodeInternal root, ValuesIterateAction visit)
    {
        ((IRootNode)root).ValuesIterate(visit);
    }

    public void GatherUsedFiles(CancellationToken cancellation, IRootNodeInternal root, ISet<uint> usedFileIds)
    {
        ((IRootNode)root).GatherUsedFiles(cancellation, usedFileIds);
    }

    internal Span<KeyIndexInfo> BuildKeyIndexInfos()
    {
        var keyIndexes = new StructList<KeyIndexInfo>();
        var fileInfos = _fileCollection is LazyFileCollectionWithFileInfos lazy
            ? lazy.FileInfosOfType(KVFileType.KeyIndex) : _fileCollection.FileInfos;
        foreach (var fileInfo in fileInfos)
        {
            var keyIndex = fileInfo.Value as IKeyIndex;
            if (keyIndex == null) continue;
            keyIndexes.Add(new KeyIndexInfo
                { Key = fileInfo.Key, Generation = keyIndex.Generation, CommitUlong = keyIndex.CommitUlong });
        }

        if (keyIndexes.Count > 1)
            keyIndexes.Sort(Comparer<KeyIndexInfo>.Create((l, r) =>
                Comparer<long>.Default.Compare(l.Generation, r.Generation)));
        return keyIndexes.AsSpan();
    }

    void LoadInfoAboutFiles(ulong? openUpToCommitUlong)
    {
        long latestGeneration = -1;
        uint latestTrLogFileId = 0;
        foreach (var fileInfo in _fileCollection.FileInfos)
        {
            if (!(fileInfo.Value is IFileTransactionLog trLog)) continue;
            if (trLog.Generation > latestGeneration)
            {
                latestGeneration = trLog.Generation;
                latestTrLogFileId = fileInfo.Key;
            }
        }

        var keyIndexes = BuildKeyIndexInfos();
        var preserveKeyIndexKey = CalculatePreserveKeyIndexKeyFromKeyIndexInfos(keyIndexes);
        var preserveKeyIndexGeneration = CalculatePreserveKeyIndexGeneration(preserveKeyIndexKey);
        var firstTrLogId = LinkTransactionLogFileIds(latestTrLogFileId);
        var firstTrLogOffset = 0u;
        var hasKeyIndex = false;
        try
        {
            while (keyIndexes.Length > 0)
            {
                var nearKeyIndex = keyIndexes.Length - 1;
                if (openUpToCommitUlong.HasValue)
                {
                    while (nearKeyIndex >= 0)
                    {
                        if (keyIndexes[nearKeyIndex].CommitUlong <= openUpToCommitUlong.Value)
                            break;
                        nearKeyIndex--;
                    }

                    if (nearKeyIndex < 0)
                    {
                        // If we have all trl files we can replay from start
                        if (GetGeneration(firstTrLogId) == 1)
                            break;
                        // Or we have to start with oldest kvi
                        nearKeyIndex = 0;
                    }
                }

                var keyIndex = keyIndexes[nearKeyIndex];
                keyIndexes.Slice(nearKeyIndex + 1).CopyTo(keyIndexes.Slice(nearKeyIndex));
                keyIndexes = keyIndexes.Slice(0, keyIndexes.Length - 1);
                var info = (IKeyIndex)_fileCollection.FileInfoByIdx(keyIndex.Key);
                _nextRoot = _lastCommitted.CreateWritableTransaction();
                try
                {
                    if (LoadKeyIndex(keyIndex.Key, info!))
                    {
                        if (firstTrLogId <= info.TrLogFileId)
                        {
                            _lastCommitted.Dispose();
                            _lastCommitted = _nextRoot!;
                            _lastCommitted!.Commit();
                            _listHead = _lastCommitted;
                            _nextRoot = null;
                            firstTrLogId = info.TrLogFileId;
                            firstTrLogOffset = info.TrLogOffset;
                            hasKeyIndex = true;
                            break;
                        }
                        else
                        {
                            Logger?.LogWarning("Ignoring " + keyIndex.Key + ".kvi because it needs " +
                                               info.TrLogFileId +
                                               ".trl, but first trl in chain is " + firstTrLogId + ".trl");
                        }
                    }
                }
                finally
                {
                    if (_nextRoot != null)
                    {
                        _nextRoot.Dispose();
                        _nextRoot = null;
                    }
                }

                // Corrupted kvi - could be removed
                MarkFileForRemoval(keyIndex.Key);
            }

            while (keyIndexes.Length > 0)
            {
                var keyIndex = keyIndexes[^1];
                keyIndexes = keyIndexes.Slice(0, keyIndexes.Length - 1);
                if (keyIndex.Key != preserveKeyIndexKey)
                    MarkFileForRemoval(keyIndex.Key);
            }

            if (!hasKeyIndex && _missingSomeTrlFiles.HasValue)
            {
                if (_lenientOpen)
                {
                    Logger?.LogWarning("No valid Kvi and lowest Trl in chain is not first. Missing " +
                                       _missingSomeTrlFiles.Value + ". LenientOpen is true, recovering data.");
                    LoadTransactionLogs(firstTrLogId, firstTrLogOffset, openUpToCommitUlong);
                }
                else
                {
                    // Opening used to delete every Trl here and open an empty database; the files now stay for a
                    // LenientOpen to recover what the remaining Trls hold.
                    var message = "No valid Kvi and lowest Trl in chain is not first. Missing " +
                                  _missingSomeTrlFiles.Value;
                    Logger?.LogWarning(message);
                    throw new BTDBException(message + ". Open with LenientOpen to recover the remaining data.");
                }
            }
            else
            {
                LoadTransactionLogs(firstTrLogId, firstTrLogOffset, openUpToCommitUlong);
            }

            if (!_readOnly)
            {
                if (openUpToCommitUlong.HasValue || latestTrLogFileId != firstTrLogId && firstTrLogId != 0 ||
                    !hasKeyIndex && _fileCollection.FileInfos.Any(p => p.Value.SubDBId == 0))
                {
                    // Need to create new trl if it cannot append to last one so it is then written to kvi
                    if (openUpToCommitUlong.HasValue && _fileIdWithTransactionLog == 0)
                    {
                        WriteStartOfNewTransactionLogFile();
                        HardFlushCurrentTransactionLog();
                        // reinitialize MemWriter because it could be garbage after HardFlush();
                        _writerWithTransactionLog = new(_fileWithTransactionLog.GetAppenderWriter());
                        UpdateTransactionLogInBTreeRoot(_lastCommitted);
                    }

                    // When not opening history commit, compaction will create KVI file
                    if (openUpToCommitUlong.HasValue)
                    {
                        CreateIndexFile(CancellationToken.None, preserveKeyIndexGeneration,
                            ReferenceDurableLastCommitted()!, true);
                    }
                }

                if (_fileIdWithTransactionLog != 0)
                {
                    if (_transactionLogSizeStrategy != null)
                        (_maxTrLogFileSize, _hardTrLogFileSize) = GetTransactionLogLimits(_fileIdWithTransactionLog);
                    _fileWithTransactionLog = FileCollection.GetFile(_fileIdWithTransactionLog);
                    _writerWithTransactionLog = new(_fileWithTransactionLog!.GetAppenderWriter());
                }

                _fileCollection.DeleteAllUnknownFiles();
            }

            foreach (var fileInfo in _fileCollection.FileInfos)
            {
                var ft = fileInfo.Value.FileType;
                if (ft is KVFileType.TransactionLog or KVFileType.PureValuesWithId or KVFileType.PureValues)
                {
                    _fileCollection.GetFile(fileInfo.Key)?.AdvisePrefetch();
                }
            }
        }
        finally
        {
            if (_nextRoot != null)
            {
                _nextRoot.Dispose();
                _nextRoot = null;
            }
        }
    }

    async ValueTask LoadInfoAboutFilesAsync(CancellationToken cancellation)
    {
        var files = (LazyFileCollectionWithFileInfos)_fileCollection;
        files.LoadInventory(cancellation);
        _transactionLogCapture?.Initialize(_fileCollection);
        var allTrlIds = files.FileIdsOfType(KVFileType.TransactionLog).Order().ToArray();
        // Higher IDs identify newer files within the KVI and TRL sequences.
        var keyIndexIds = files.FileIdsOfType(KVFileType.KeyIndex).OrderDescending().ToArray();
        var latestTrLogFileId = allTrlIds.LastOrDefault();
        HashSet<uint>? keyIndexReferences = null;
        var firstTrLogId = 0u;
        var firstTrLogOffset = 0u;
        var hasKeyIndex = false;
        var selectedKeyIndexId = 0u;
        // A KVI is typically a fifth to a third of the database: download (cold) or validate (warm) the TRLs it
        // replays and every file it references while it loads, instead of after it. Shared with later prefetches.
        var prefetching = new HashSet<uint>();
        var prefetches = new List<Task>();
        // On the thread pool: a collection may validate a cached copy synchronously, which must not stall the load.
        void StartPrefetch(uint fileId)
        {
            if (prefetching.Add(fileId))
                prefetches.Add(Task.Run(() => files.PrefetchAsync(fileId, cancellation).AsTask(), cancellation));
        }
        try
        {
            foreach (var id in keyIndexIds)
            {
                if (await files.FileInfoByIdxAsync(id, cancellation).ConfigureAwait(false) is not IKeyIndex info)
                {
                    files.MakeIdxUnknown(id);
                    continue;
                }
                if (info.TrLogFileId != 0 && !allTrlIds.Contains(info.TrLogFileId)) continue;
                // The KVI starts first so it never queues behind the TRL prefetches in the collection's transfer
                // bound. Streaming loads it while it downloads (cold) or while its checksum runs (warm).
                var streaming = files.StartStreamingRead(id, cancellation);
                var keyIndexPrefetch = streaming == null ? files.PrefetchAsync(id, cancellation).AsTask() : null;
                if (info.TrLogFileId != 0)
                    foreach (var trlId in allTrlIds)
                        if (trlId >= info.TrLogFileId) StartPrefetch(trlId);
                if (keyIndexPrefetch != null) await keyIndexPrefetch.ConfigureAwait(false);
                _nextRoot = _lastCommitted.CreateWritableTransaction();
                try
                {
                    var loaded = LoadKeyIndex(id, info, out var usedFileIds, StartPrefetch, streaming);
                    if (streaming != null && !await streaming.CompleteAsync(cancellation).ConfigureAwait(false))
                    {
                        // A cached copy failed its checksum after loading: load the downloaded file instead.
                        streaming.Dispose();
                        streaming = null;
                        _nextRoot.Dispose();
                        _nextRoot = _lastCommitted.CreateWritableTransaction();
                        await files.PrefetchAsync(id, cancellation).ConfigureAwait(false);
                        loaded = LoadKeyIndex(id, info, out usedFileIds, StartPrefetch);
                    }
                    streaming?.Dispose();
                    streaming = null;
                    if (!loaded)
                    {
                        files.MakeIdxUnknown(id);
                        continue;
                    }
                    firstTrLogId = await LinkTransactionLogFileIdsAsync(latestTrLogFileId, info.TrLogFileId,
                        cancellation).ConfigureAwait(false);
                    if (firstTrLogId != info.TrLogFileId) continue;
                    _lastCommitted.Dispose();
                    _lastCommitted = _nextRoot!;
                    _lastCommitted.Commit();
                    _listHead = _lastCommitted;
                    _nextRoot = null;
                    firstTrLogOffset = info.TrLogOffset;
                    hasKeyIndex = true;
                    selectedKeyIndexId = id;
                    keyIndexReferences = usedFileIds;
                    if (info.TrLogFileId != 0) keyIndexReferences.Add(info.TrLogFileId);
                    _replicationKeyIndexReferences = keyIndexReferences;
                    _replicationKeyIndexTrlId = info.TrLogFileId;
                    _replicationKeyIndexTrlOffset = info.TrLogOffset;
                    _hasReplicationKeyIndex = true;
                    break;
                }
                finally
                {
                    streaming?.Dispose();
                    if (_nextRoot != null)
                    {
                        _nextRoot.Dispose();
                        _nextRoot = null;
                    }
                }
            }

            // Older KVI cleanup needs only inventory IDs, never their native headers.
            foreach (var id in keyIndexIds)
                if (id != selectedKeyIndexId)
                    files.MakeIdxUnknown(id);
            if (!hasKeyIndex)
                firstTrLogId = await LinkTransactionLogFileIdsAsync(latestTrLogFileId, 0, cancellation)
                    .ConfigureAwait(false);

            if (!hasKeyIndex && _missingSomeTrlFiles.HasValue)
                throw new System.IO.InvalidDataException("Published replication history is missing a required TRL or usable KVI.");
            var unfinished = await LoadTransactionLogsAsync(firstTrLogId, firstTrLogOffset, cancellation).ConfigureAwait(false);

            if (!_readOnly)
            {
                if (_fileIdWithTransactionLog != 0)
                {
                    if (_transactionLogSizeStrategy != null)
                        (_maxTrLogFileSize, _hardTrLogFileSize) = GetTransactionLogLimits(_fileIdWithTransactionLog);
                    _fileWithTransactionLog = FileCollection.GetFile(_fileIdWithTransactionLog);
                    _writerWithTransactionLog = new(_fileWithTransactionLog!.GetAppenderWriter());
                }
            }

            // Start every requested prefetch before awaiting any of them. The collection owns transfer concurrency.
            var prefetchIds = keyIndexReferences?.ToArray() ?? files.FileIdsOfType(KVFileType.TransactionLog).ToArray();
            await Task.WhenAll(prefetchIds.Select(id => files.PrefetchAsync(id, cancellation).AsTask()))
                .ConfigureAwait(false);
            // Early prefetches for a rejected KVI candidate are not required; only observe them.
            foreach (var prefetch in prefetches) await prefetch.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            TransactionLogPosition? restored = null;
            if (!_readOnly)
            {
                var tail = _fileIdWithTransactionLog != 0 ? _fileIdWithTransactionLog : _fileIdWithPreviousTransactionLog;
                if (unfinished)
                {
                    // The restored base is the published end that the terminating successor continues, so activation
                    // and followers compare from bytes the remote inventory holds.
                    restored = new(tail, checked((uint)_fileCollection.GetFile(tail)!.GetSize()));
                    TerminateUnfinishedTransaction();
                }
                else if (tail != 0 && files.IsLegacyTransactionLog(tail))
                {
                    // Every node starts from the remote inventory. Publish the same header before any local work
                    // can affect allocation; conditional creation reconciles concurrent startup attempts.
                    WriteStartOfNewTransactionLogFile();
                    HardFlushCurrentTransactionLog();
                    await files.PublishTransactionLogHeaderAsync(_fileWithTransactionLog, cancellation).ConfigureAwait(false);
                    AdvanceReplicationStructuralBoundary(_lastCommitted, _fileIdWithTransactionLog,
                        checked((uint)_writerWithTransactionLog.GetCurrentPosition()));
                }
                _fileCollection.DeleteAllUnknownFiles();
            }
            ReplicationRestoredPosition = restored ?? new(_lastCommitted.TrLogFileId, _lastCommitted.TrLogOffset);
        }
        catch
        {
            // A failed open leaves no prefetch it started running or starting afterwards: a late one could otherwise
            // begin a new download attempt after the caller has already seen the failure.
            foreach (var prefetch in prefetches) await prefetch.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            throw;
        }
        finally
        {
            if (_nextRoot != null)
            {
                _nextRoot.Dispose();
                _nextRoot = null;
            }
        }
    }

    bool MarkFileForRemoval(uint fileId)
    {
        var file = _fileCollection.GetFile(fileId);
        var wasTrl = false;
        if (file != null)
        {
            wasTrl = IsReplication
                ? ((LazyFileCollectionWithFileInfos)_fileCollection).FileTypeByIdx(fileId) == KVFileType.TransactionLog
                : _fileCollection.FileInfoByIdx(fileId)?.FileType == KVFileType.TransactionLog;
            Logger?.FileMarkedForDelete(file.Index);
        }

        else
            Logger?.LogWarning($"Marking for delete file id {fileId} unknown in file collection.");

        _fileCollection.MakeIdxUnknown(fileId);
        return wasTrl;
    }

    bool IKeyValueDBInternal.LoadUsedFilesFromKeyIndex(uint fileId, IKeyIndex info)
    {
        return LoadUsedFilesFromKeyIndex(fileId, info);
    }

    public long CalculatePreserveKeyIndexGeneration(uint preserveKeyIndexKey)
    {
        if (preserveKeyIndexKey <= 0) return -1;
        return preserveKeyIndexKey < uint.MaxValue ? GetGeneration(preserveKeyIndexKey) : long.MaxValue;
    }

    internal uint CalculatePreserveKeyIndexKeyFromKeyIndexInfos(ReadOnlySpan<KeyIndexInfo> keyIndexes)
    {
        var preserveKeyIndexKey = uint.MaxValue;
        var preserveHistoryUpToCommitUlong = (ulong)Interlocked.Read(ref _preserveHistoryUpToCommitUlong);
        if (preserveHistoryUpToCommitUlong != ulong.MaxValue)
        {
            var nearKeyIndex = keyIndexes.Length - 1;
            while (nearKeyIndex >= 0)
            {
                if (keyIndexes[nearKeyIndex].CommitUlong <= preserveHistoryUpToCommitUlong)
                {
                    preserveKeyIndexKey = keyIndexes[nearKeyIndex].Key;
                    break;
                }

                nearKeyIndex--;
            }

            if (nearKeyIndex < 0)
                preserveKeyIndexKey = 0;
        }

        return preserveKeyIndexKey;
    }

    async ValueTask<long> IKeyValueDBInternal.ReplaceBTreeValues(CancellationToken cancellation,
        RefDictionary<ulong, uint> newPositionMap, uint targetFileId)
    {
        return await ReplaceBTreeValues(cancellation, newPositionMap, targetFileId);
    }

    async ValueTask<long[]> IKeyValueDBInternal.CreateIndexFile(CancellationToken cancellation,
        long preserveKeyIndexGeneration)
    {
        return CreateIndexFile(cancellation, preserveKeyIndexGeneration,
            await ReferenceDurableLastCommittedAsync().ConfigureAwait(false));
    }

    // A key index points at transaction log commands up to its root's position, so they must be durable before the
    // index is: otherwise a crash could keep the index and lose the commands its values are read from. A writing
    // transaction may be appending, so the log is flushed only while none is running; null when the root is then
    // not durable yet.
    IRootNodeInternal? ReferenceDurableLastCommitted()
    {
        lock (_writeLock)
        {
            if (_writingTransaction == null) HardFlushTransactionLog();
            var root = ReferenceAndGetLastCommitted();
            if (_writingTransaction == null || IsDurable((IRootNode)root)) return root;
            DereferenceRootNodeInternal(root);
            return null;
        }
    }

    async ValueTask<IRootNodeInternal> ReferenceDurableLastCommittedAsync()
    {
        lock (_writeLock)
        {
            if (_writingTransaction == null)
            {
                HardFlushTransactionLog();
                return ReferenceAndGetLastCommitted();
            }
        }

        using var transaction = await StartWritingTransactionCore(false, default).ConfigureAwait(false);
        HardFlushTransactionLog();
        return ReferenceAndGetLastCommitted();
    }

    MemWriter IKeyValueDBInternal.StartPureValuesFile(out uint fileId)
    {
        return StartPureValuesFile(out fileId);
    }

    long[] CreateIndexFile(CancellationToken cancellation, long preserveKeyIndexGeneration, IRootNodeInternal root,
        bool fullSpeed = false)
    {
        try
        {
            var idxFileId = CreateKeyIndexFile((IRootNode)root, cancellation, fullSpeed);
            _transactionLogsWaitForKeyIndex = false;
            MarkAsUnknown(_fileCollection.FileInfos.Where(p =>
                p.Value.FileType == KVFileType.KeyIndex && p.Key != idxFileId &&
                p.Value.Generation != preserveKeyIndexGeneration).Select(p => p.Key));
            AdjustFileSize();
            return ((FileKeyIndex)_fileCollection.FileInfoByIdx(idxFileId))!.UsedFilesInOlderGenerations!;
        }
        finally
        {
            DereferenceRootNodeInternal(root);
        }
    }

    internal bool LoadUsedFilesFromKeyIndex(uint fileId, IKeyIndex info)
    {
        try
        {
            var file = FileCollection.GetFile(fileId);
            var readerController = file!.GetExclusiveReader();
            var reader = new MemReader(readerController);
            FileKeyIndex.SkipHeader(ref reader);
            var keyCount = info.KeyValueCount;
            var usedFileIds = new HashSet<uint>();
            if (info.Compression == KeyIndexCompression.Old)
            {
                for (var i = 0; i < keyCount; i++)
                {
                    var keyLength = reader.ReadVInt32();
                    reader.SkipBlock((uint)keyLength);
                    var vFileId = reader.ReadVUInt32();
                    if (vFileId > 0) usedFileIds.Add(vFileId);
                    reader.SkipVUInt32();
                    reader.SkipVInt32();
                }
            }
            else
            {
                var decompressedReader =
                    _kviCompressionStrategy.StartDecompression(info.Compression, reader);
                try
                {
                    for (var i = 0; i < keyCount; i++)
                    {
                        decompressedReader.SkipVUInt32();
                        var keyLengthWithoutPrefix = (int)decompressedReader.ReadVUInt32();
                        decompressedReader.SkipBlock((uint)keyLengthWithoutPrefix);
                        var vFileId = decompressedReader.ReadVUInt32();
                        if (vFileId > 0) usedFileIds.Add(vFileId);
                        decompressedReader.SkipVUInt32();
                        decompressedReader.SkipVInt32();
                    }
                }
                finally
                {
                    _kviCompressionStrategy.FinishDecompression(info.Compression, decompressedReader, ref reader);
                }
            }

            var trlGeneration = GetGeneration(info.TrLogFileId);
            info.UsedFilesInOlderGenerations = usedFileIds.Select(GetGenerationIgnoreMissing)
                .Where(gen => gen < trlGeneration).OrderBy(a => a).ToArray();

            return TestKviMagicEndMarker(fileId, ref reader, file, info.HasChecksum);
        }
        catch (Exception)
        {
            return false;
        }
    }

    bool LoadKeyIndex(uint fileId, IKeyIndex info)
    {
        try
        {
            if (!LoadKeyIndex(fileId, info, out var usedFileIds)) return false;
            var trlGeneration = GetGeneration(info.TrLogFileId);
            info.UsedFilesInOlderGenerations = usedFileIds.Select(GetGenerationIgnoreMissing)
                .Where(gen => gen < trlGeneration).OrderBy(gen => gen).ToArray();
            return true;
        }
        catch (Exception) { return false; }
    }

    bool LoadKeyIndex(uint fileId, IKeyIndex info, out HashSet<uint> usedFileIds, Action<uint>? referenced = null,
        IStreamingFileRead? streaming = null)
    {
        var replicatedFiles = FileCollection as LazyFileCollectionWithFileInfos;
        var referencedFiles = new HashSet<uint>();
        usedFileIds = referencedFiles;
        try
        {
            IMemReader readerController;
            ulong fileSize;
            if (streaming != null)
            {
                readerController = streaming.Reader;
                fileSize = streaming.Length;
            }
            else
            {
                var file = FileCollection.GetFile(fileId);
                readerController = file!.GetExclusiveReader();
                fileSize = file.GetSize();
            }
            var reader = new MemReader(readerController);
            FileKeyIndex.SkipHeader(ref reader);
            var keyCount = info.KeyValueCount;
            _nextRoot!.TrLogFileId = info.TrLogFileId;
            _nextRoot.TrLogOffset = info.TrLogOffset;
            _nextRoot.CommitUlong = info.CommitUlong;
            if (info.Ulongs != null)
                for (var i = 0u; i < info.Ulongs.Length; i++)
                {
                    _nextRoot.SetUlong(i, info.Ulongs[i]);
                }

            var checksum = info.HasChecksum ? new KeyIndexChecksum(info) : null;
            var cursor = _nextRoot.CreateCursor();
            // The tree is built as the keys come, so a damaged key out of order would make lookups miss keys.
            var lastKey = ByteBuffer.NewEmpty();
            var anyKey = false;
            void CheckOrder(in ByteBuffer key)
            {
                if (anyKey && key.AsSyncReadOnlySpan().SequenceCompareTo(lastKey.AsSyncReadOnlySpan()) <= 0)
                    throw new BTDBException("Corrupted DB");
                anyKey = true;
                lastKey = key;
            }

            if (info.Compression == KeyIndexCompression.Old)
            {
                cursor.BuildTree(keyCount, ref reader,
                    (ref MemReader reader2, ref ByteBuffer key, in Span<byte> trueValue) =>
                    {
                        var keyLength = reader2.ReadVInt32();
                        // A damaged length must fail as damage before it is allocated.
                        if (Beyond(fileSize, reader2.GetCurrentPosition(), Math.Abs((long)keyLength)))
                            throw new BTDBException("Corrupted DB");
                        key = ByteBuffer.NewAsync(new byte[Math.Abs(keyLength)]);
                        reader2.ReadBlock(key.AsSyncSpan());
                        if (keyLength < 0)
                        {
                            _compression.DecompressKey(ref key);
                        }

                        CheckOrder(key);

                        trueValue.Clear();
                        var vFileId = reader2.ReadVUInt32();
                        if (vFileId != 0 && replicatedFiles != null)
                            vFileId = replicatedFiles.GetLocalFileId(vFileId);
                        if (vFileId > 0 && referencedFiles.Add(vFileId)) referenced?.Invoke(vFileId);
                        MemoryMarshal.Write(trueValue, vFileId);
                        var valueOfs = reader2.ReadVUInt32();
                        var valueSize = reader2.ReadVInt32();
                        if (vFileId == 0)
                        {
                            var len = valueSize >> 24;
                            trueValue[4] = (byte)len;
                            switch (len)
                            {
                                case 7:
                                    trueValue[11] = (byte)(valueOfs >> 24);
                                    goto case 6;
                                case 6:
                                    trueValue[10] = (byte)(valueOfs >> 16);
                                    goto case 5;
                                case 5:
                                    trueValue[9] = (byte)(valueOfs >> 8);
                                    goto case 4;
                                case 4:
                                    trueValue[8] = (byte)valueOfs;
                                    goto case 3;
                                case 3:
                                    trueValue[7] = (byte)valueSize;
                                    goto case 2;
                                case 2:
                                    trueValue[6] = (byte)(valueSize >> 8);
                                    goto case 1;
                                case 1:
                                    trueValue[5] = (byte)(valueSize >> 16);
                                    break;
                                case 0:
                                    break;
                                default:
                                    throw new BTDBException("Corrupted DB");
                            }
                        }
                        else
                        {
                            MemoryMarshal.Write(trueValue.Slice(4), valueOfs);
                            MemoryMarshal.Write(trueValue.Slice(8), valueSize);
                        }
                    });
            }
            else
            {
                var uncompressed = info.Compression == KeyIndexCompression.None;
                var decompressionReader =
                    _kviCompressionStrategy.StartDecompression(info.Compression, reader);
                try
                {
                    var prevKey = ByteBuffer.NewEmpty();
                    cursor.BuildTree(keyCount, ref decompressionReader,
                        (ref MemReader reader2, ref ByteBuffer key, in Span<byte> trueValue) =>
                        {
                            var prefixLen = reader2.ReadVUInt32();
                            var keyLengthWithoutPrefix = reader2.ReadVUInt32();
                            // A damaged length must fail as damage before it is allocated; uncompressed, the rest of
                            // the file bounds it.
                            if (prefixLen > prevKey.Length || uncompressed &&
                                Beyond(fileSize, reader2.GetCurrentPosition(), keyLengthWithoutPrefix))
                                throw new BTDBException("Corrupted DB");
                            var keyLen = checked((int)(prefixLen + keyLengthWithoutPrefix));
                            key.Expand(keyLen);
                            Array.Copy(prevKey.Buffer!, prevKey.Offset, key.Buffer!, key.Offset, (int)prefixLen);
                            reader2.ReadBlock(key.Slice((int)prefixLen).AsSyncSpan());
                            CheckOrder(key);
                            prevKey = key;
                            var storedFileId = reader2.ReadVUInt32();
                            var vFileId = storedFileId;
                            if (vFileId != 0 && replicatedFiles != null)
                                vFileId = replicatedFiles.GetLocalFileId(vFileId);
                            if (vFileId > 0 && referencedFiles.Add(vFileId)) referenced?.Invoke(vFileId);
                            trueValue.Clear();
                            MemoryMarshal.Write(trueValue, vFileId);
                            var valueOfs = reader2.ReadVUInt32();
                            var valueSize = reader2.ReadVInt32();
                            checksum?.AppendKeyValue(key.AsSyncReadOnlySpan(), default, storedFileId, valueOfs,
                                valueSize);
                            if (vFileId == 0)
                            {
                                var len = valueSize >> 24;
                                trueValue[4] = (byte)len;
                                switch (len)
                                {
                                    case 7:
                                        trueValue[11] = (byte)(valueOfs >> 24);
                                        goto case 6;
                                    case 6:
                                        trueValue[10] = (byte)(valueOfs >> 16);
                                        goto case 5;
                                    case 5:
                                        trueValue[9] = (byte)(valueOfs >> 8);
                                        goto case 4;
                                    case 4:
                                        trueValue[8] = (byte)valueOfs;
                                        goto case 3;
                                    case 3:
                                        trueValue[7] = (byte)valueSize;
                                        goto case 2;
                                    case 2:
                                        trueValue[6] = (byte)(valueSize >> 8);
                                        goto case 1;
                                    case 1:
                                        trueValue[5] = (byte)(valueSize >> 16);
                                        break;
                                    case 0:
                                        break;
                                    default:
                                        throw new BTDBException("Corrupted DB");
                                }
                            }
                            else
                            {
                                MemoryMarshal.Write(trueValue.Slice(4), valueOfs);
                                MemoryMarshal.Write(trueValue.Slice(8), valueSize);
                            }
                        });
                }
                finally
                {
                    _kviCompressionStrategy.FinishDecompression(info.Compression, decompressionReader, ref reader);
                }
            }

            return TestKviMagicEndMarker(fileId, ref reader, fileSize, info.HasChecksum, checksum);
        }
        catch (Exception)
        {
            return false;
        }
    }

    bool TestKviMagicEndMarker(uint fileId, ref MemReader reader, IFileCollectionFile file, bool hasChecksum) =>
        TestKviMagicEndMarker(fileId, ref reader, file.GetSize(), hasChecksum, null);

    /// A file with a checksum must end with the marker and the checksum, which is compared when given.
    bool TestKviMagicEndMarker(uint fileId, ref MemReader reader, ulong fileSize, bool hasChecksum,
        KeyIndexChecksum? checksum)
    {
        if (!hasChecksum && reader.Eof) return true;
        var trailerLength = hasChecksum ? 12u : 4u;
        if ((ulong)reader.GetCurrentPosition() + trailerLength == fileSize &&
            reader.ReadInt32BE() == EndOfIndexFileMarker &&
            (!hasChecksum || reader.ReadUInt64LE() is var stored && (checksum == null || stored == checksum.Digest())))
            return true;
        if (_lenientOpen)
        {
            Logger?.LogWarning("End of Kvi " + fileId + " had some garbage" + (hasChecksum ? " or a wrong checksum" : "") +
                               " at " + (reader.GetCurrentPosition() - 4) + " ignoring that because of LenientOpen");
            return true;
        }

        return false;
    }

    void LoadTransactionLogs(uint firstTrLogId, uint firstTrLogOffset, ulong? openUpToCommitUlong)
    {
        while (firstTrLogId != 0 && firstTrLogId != uint.MaxValue)
        {
            _fileIdWithTransactionLog = 0;
            if (LoadTransactionLog(firstTrLogId, firstTrLogOffset, openUpToCommitUlong))
            {
                _fileIdWithTransactionLog = firstTrLogId;
            }

            firstTrLogOffset = 0;
            _fileIdWithPreviousTransactionLog = firstTrLogId;
            var fileInfo = _fileCollection.FileInfoByIdx(firstTrLogId);
            if (fileInfo == null)
                return;
            firstTrLogId = ((IFileTransactionLog)fileInfo).NextFileId;
        }
    }

    /// Returns true when the replayed history ends inside a transaction that the caller must terminate.
    async ValueTask<bool> LoadTransactionLogsAsync(uint firstTrLogId, uint firstTrLogOffset,
        CancellationToken cancellation)
    {
        var files = (LazyFileCollectionWithFileInfos)_fileCollection;
        while (firstTrLogId != 0 && firstTrLogId != uint.MaxValue)
        {
            await files.PrefetchAsync(firstTrLogId, cancellation).ConfigureAwait(false);
            _fileIdWithTransactionLog = 0;
            if (LoadTransactionLog(firstTrLogId, firstTrLogOffset, null))
            {
                _fileIdWithTransactionLog = firstTrLogId;
            }

            firstTrLogOffset = 0;
            _fileIdWithPreviousTransactionLog = firstTrLogId;
            var fileInfo = _fileCollection.FileInfoByIdx(firstTrLogId);
            if (fileInfo == null)
                return false;
            firstTrLogId = ((IFileTransactionLog)fileInfo).NextFileId;
        }
        if (_readOnly || _nextRoot == null || _lastCommitted.TrLogFileId == 0 ||
            (_fileIdWithPreviousTransactionLog == _lastCommitted.TrLogFileId &&
             _fileCollection.GetFile(_lastCommitted.TrLogFileId).GetSize() == _lastCommitted.TrLogOffset))
            return false;
        _nextRoot.Dispose();
        _nextRoot = null;
        _fileIdWithTransactionLog = 0;
        if (!files.IsLegacyTransactionLog(_fileIdWithPreviousTransactionLog)) return true;
        // An unfinished legacy tail predates replication, so no leader published part of it: rewind it before
        // the transition header, which startup publishes without authority.
        files.RewindUncommittedTransactionLogs(_lastCommitted.TrLogFileId, _lastCommitted.TrLogOffset);
        _fileIdWithTransactionLog = _lastCommitted.TrLogFileId;
        _fileIdWithPreviousTransactionLog = _lastCommitted.TrLogFileId;
        return false;
    }

    // A crash or lost authority may publish only the first files of a transaction, and replay leaves it pending.
    // Every node restored from that history ends it with the same native rollback at the start of the deterministic
    // successor of the last published file. Regenerating the suffix in place would require every candidate to
    // reproduce bytes that the previous leader published; a nondeterministic or changed execution would then block
    // every takeover. Nothing is published here: only a leader publishes the successor, after adopting the tail.
    void TerminateUnfinishedTransaction()
    {
        WriteStartOfNewTransactionLogFile();
        _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.Rollback);
        _writerWithTransactionLog.Flush();
        var offset = checked((uint)_writerWithTransactionLog.GetCurrentPosition());
        AdvanceReplicationStructuralBoundary(_lastCommitted, _fileIdWithTransactionLog, offset);
        _transactionLogCapture?.Complete(_fileIdWithTransactionLog, offset);
    }

    void AdvanceReplicationStructuralBoundary(IRootNode root, uint fileId, uint offset)
    {
        // A header changes position without changing data. Keep the restored KVI's value dependencies pinned
        // across pointer-only compaction exactly as if the root had stayed at its original KVI cut.
        if (_hasReplicationKeyIndex && root.TrLogFileId == _replicationKeyIndexTrlId &&
            root.TrLogOffset == _replicationKeyIndexTrlOffset)
            (_replicationKeyIndexTrlId, _replicationKeyIndexTrlOffset) = (fileId, offset);
        root.TrLogFileId = fileId;
        root.TrLogOffset = offset;
    }

    // Return true if it is suitable for continuing writing new transactions
    bool LoadTransactionLog(uint fileId, uint logOffset, ulong? openUpToCommitUlong)
    {
        var result = LoadTransactionLogCore(fileId, logOffset, openUpToCommitUlong, ref _lastCommitted,
            ref _nextRoot);
        _listHead = _lastCommitted;
        return result;
    }

    bool LoadTransactionLogCore(uint fileId, uint logOffset, ulong? openUpToCommitUlong,
        ref IRootNode committed, ref IRootNode? next, uint endOffset = uint.MaxValue,
        FileCollectionFileReader? replayReader = null)
    {
        if (openUpToCommitUlong.HasValue && committed.CommitUlong >= openUpToCommitUlong)
        {
            return false;
        }

        Span<byte> trueValue = stackalloc byte[12];
        // Lengths a command declares are of bytes that follow it in this file; a damaged one can claim more.
        var fileSize = FileCollection.GetFile(fileId)!.GetSize();
        var readerController = (IMemReader?)replayReader ?? FileCollection.GetFile(fileId)!.GetExclusiveReader();
        var reader = new MemReader(readerController);
        try
        {
            if (logOffset == 0)
            {
                FileTransactionLog.SkipHeader(ref reader);
                if (IsReplication && next == null && (committed.TrLogFileId == 0 ||
                    (_fileCollection.FileInfoByIdx(fileId) is IFileTransactionLog { Generation: 0 } current &&
                     (fileId & 1) != 0 && current.PreviousFileId != 0 &&
                     _fileCollection.FileInfoByIdx(current.PreviousFileId) is IFileTransactionLog previous &&
                     ((current.PreviousFileId & 1) == 0 || previous.Generation != 0))))
                {
                    AdvanceReplicationStructuralBoundary(committed, fileId, (uint)reader.GetCurrentPosition());
                }
            }
            else if (replayReader == null)
            {
                reader.SkipBlock(logOffset);
            }

            if (reader.Eof) return true;
            var afterTemporaryEnd = false;
            var finishReading = false;
            var applicationCommit = false;
            ICursor cursor;
            ICursor cursor2;
            if (next != null)
            {
                cursor = next.CreateCursor();
                cursor2 = next.CreateCursor();
            }
            else
            {
                cursor = committed.CreateCursor();
                cursor2 = committed.CreateCursor();
            }

            while (reader.GetCurrentPosition() < endOffset && !reader.Eof)
            {
                if (finishReading)
                {
                    return false;
                }

                var command = (KVCommandType)reader.ReadUInt8();
                afterTemporaryEnd = false;
                switch (command & KVCommandType.CommandMask)
                {
                    case KVCommandType.CreateOrUpdateDeprecated:
                    case KVCommandType.CreateOrUpdate:
                    {
                        if (next == null) return false;
                        var keyLen = reader.ReadVInt32();
                        var valueLen = reader.ReadVInt32();
                        if (keyLen < 0 || valueLen < 0 ||
                            Beyond(fileSize, reader.GetCurrentPosition(), (long)keyLen + valueLen))
                            return StopReplay(ref next);
                        var key = new byte[keyLen];
                        reader.ReadBlock(key);
                        var keyBuf = ByteBuffer.NewAsync(key);
                        if ((command & KVCommandType.FirstParamCompressed) != 0)
                        {
                            _compression.DecompressKey(ref keyBuf);
                        }

                        trueValue.Clear();
                        var valueOfs = (uint)reader.GetCurrentPosition();
                        var valueSize = (command & KVCommandType.SecondParamCompressed) != 0 ? -valueLen : valueLen;
                        if (valueLen <= MaxValueSizeInlineInMemory &&
                            (command & KVCommandType.SecondParamCompressed) == 0)
                        {
                            trueValue[4] = (byte)valueLen;
                            reader.ReadBlock(ref MemoryMarshal.GetReference(trueValue.Slice(5, valueLen)),
                                (uint)valueLen);
                        }
                        else
                        {
                            MemoryMarshal.Write(trueValue, fileId);
                            MemoryMarshal.Write(trueValue.Slice(4), valueOfs);
                            MemoryMarshal.Write(trueValue.Slice(8), valueSize);
                            reader.SkipBlock((uint)valueLen);
                        }

                        cursor.Upsert(keyBuf.AsSyncReadOnlySpan(), trueValue);
                        break;
                    }
                    case KVCommandType.UpdateKeySuffix:
                    {
                        if (next == null) return false;
                        var keyPrefix = reader.ReadVUInt32();
                        var keyLen = reader.ReadVUInt32();
                        if (keyPrefix > keyLen || Beyond(fileSize, reader.GetCurrentPosition(), keyLen))
                            return StopReplay(ref next);
                        var key = new byte[keyLen];
                        reader.ReadBlock(key);
                        if (!cursor.FindFirst(key.AsSpan(0, (int)keyPrefix)))
                        {
                            if (!_lenientOpen)
                            {
                                next = null;
                                return false;
                            }

                            break;
                        }

                        cursor.UpdateKeySuffix(key);
                        break;
                    }
                    case KVCommandType.EraseOne:
                    {
                        if (next == null) return false;
                        var keyLen = reader.ReadVInt32();
                        if (keyLen < 0 || Beyond(fileSize, reader.GetCurrentPosition(), keyLen))
                            return StopReplay(ref next);
                        var key = new byte[keyLen];
                        reader.ReadBlock(key);
                        var keyBuf = ByteBuffer.NewAsync(key);
                        if ((command & KVCommandType.FirstParamCompressed) != 0)
                        {
                            _compression.DecompressKey(ref keyBuf);
                        }

                        if (cursor.FindExact(keyBuf.AsSyncReadOnlySpan()))
                        {
                            cursor.Erase();
                        }
                        else if (!_lenientOpen)
                        {
                            next = null;
                            return false;
                        }

                        break;
                    }
                    case KVCommandType.EraseRange:
                    {
                        if (next == null) return false;
                        var keyLen1 = reader.ReadVInt32();
                        var keyLen2 = reader.ReadVInt32();
                        if (keyLen1 < 0 || keyLen2 < 0 ||
                            Beyond(fileSize, reader.GetCurrentPosition(), (long)keyLen1 + keyLen2))
                            return StopReplay(ref next);
                        var key = new byte[keyLen1];
                        reader.ReadBlock(key);
                        var keyBuf = ByteBuffer.NewAsync(key);
                        if ((command & KVCommandType.FirstParamCompressed) != 0)
                        {
                            _compression.DecompressKey(ref keyBuf);
                        }

                        var findResult = cursor.Find(keyBuf.AsSyncReadOnlySpan());
                        if (findResult != FindResult.Exact && !_lenientOpen)
                        {
                            next = null;
                            return false;
                        }

                        if (findResult == FindResult.Previous) cursor.MoveNext();
                        key = new byte[keyLen2];
                        reader.ReadBlock(key);
                        keyBuf = ByteBuffer.NewAsync(key);
                        if ((command & KVCommandType.SecondParamCompressed) != 0)
                        {
                            _compression.DecompressKey(ref keyBuf);
                        }

                        findResult = cursor2.Find(keyBuf.AsSyncReadOnlySpan());
                        if (findResult != FindResult.Exact && !_lenientOpen)
                        {
                            next = null;
                            return false;
                        }

                        if (findResult == FindResult.Next) cursor2.MovePrevious();
                        cursor.EraseTo(cursor2);
                        break;
                    }
                    case KVCommandType.DeltaUlongs:
                    {
                        if (next == null) return false;
                        var idx = reader.ReadVUInt32();
                        if (idx >= Array.MaxLength) return StopReplay(ref next);
                        var delta = reader.ReadVUInt64();
                        // overflow is expected in case Ulong is decreasing but that should be rare
                        next.SetUlong(idx, unchecked(next.GetUlong(idx) + delta));
                        break;
                    }
                    case KVCommandType.TransactionStart:
                        if (!reader.CheckMagic(MagicStartOfTransaction[1..]))
                            return StopReplay(ref next);
                        // A transaction still open here was abandoned: its writer crashed before the commit, and
                        // replay after the crash dropped it and started this one, usually in the next file.
                        next?.Dispose();
                        next = committed.CreateWritableTransaction();
                        cursor.SetNewRoot(next);
                        cursor2.SetNewRoot(next);
                        break;
                    case KVCommandType.CommitWithDeltaUlong:
                        if (next == null) return false;
                        var deltaUlong = reader.ReadVUInt64();
                        applicationCommit = deltaUlong != 0;
                        unchecked // overflow is expected in case commitUlong is decreasing but that should be rare
                        {
                            next.CommitUlong += deltaUlong;
                        }

                        goto case KVCommandType.Commit;
                    case KVCommandType.Commit:
                        if (next == null) return false;
                        next.TrLogFileId = fileId;
                        next.TrLogOffset = (uint)reader.GetCurrentPosition();
                        if (!applicationCommit) _transactionLogCapture?.CommitNonApplication(fileId, next.TrLogOffset);
                        applicationCommit = false;
                        committed.Dispose();
                        next.Commit();
                        committed = next;
                        next = null;
                        if (openUpToCommitUlong.HasValue && committed.CommitUlong >= openUpToCommitUlong)
                        {
                            finishReading = true;
                        }

                        break;
                    case KVCommandType.Rollback:
                        if (next == null) return false;
                        next.Dispose();
                        next = null;
                        if (IsReplication)
                        {
                            committed.TrLogFileId = fileId;
                            committed.TrLogOffset = (uint)reader.GetCurrentPosition();
                        }
                        break;
                    case KVCommandType.EndOfFile:
                        return false;
                    case KVCommandType.TemporaryEndOfFile:
                        committed.TrLogFileId = fileId;
                        committed.TrLogOffset = (uint)reader.GetCurrentPosition();
                        afterTemporaryEnd = true;
                        break;
                    default:
                        if (next != null)
                        {
                            next.Dispose();
                            next = null;
                        }

                        return false;
                }
            }

            // Reuse a complete replication EOF without rotating its native ID. An unfinished transaction is
            // rewound by asynchronous replication open; garbage and sealed EOF markers remain non-appendable.
            // Standalone crash recovery remains unchanged.
            return afterTemporaryEnd || IsReplication && next == null && reader.Eof &&
                committed.TrLogFileId == fileId && committed.TrLogOffset == reader.GetCurrentPosition();
        }
        // A truncated or garbled command ends replay like the end of the log after a crash.
        catch (Exception e) when (e is EndOfStreamException or InvalidDataException)
        {
            return StopReplay(ref next);
        }
    }

    static bool Beyond(ulong fileSize, long position, long length) => length > (long)fileSize - position;

    /// Ends replay before the unfinished transaction, whose changes are dropped.
    static bool StopReplay(ref IRootNode? next)
    {
        next?.Dispose();
        next = null;
        return false;
    }

    async ValueTask<uint> LinkTransactionLogFileIdsAsync(uint latestTrLogFileId, uint stopAt,
        CancellationToken cancellation)
    {
        var files = (LazyFileCollectionWithFileInfos)_fileCollection;
        var nextId = 0u;
        var currentId = latestTrLogFileId;
        _missingSomeTrlFiles = null;
        while (currentId != 0)
        {
            if (await files.FileInfoByIdxAsync(currentId, cancellation).ConfigureAwait(false) is not IFileTransactionLog trl)
            {
                _missingSomeTrlFiles = currentId;
                break;
            }
            trl.NextFileId = nextId;
            nextId = currentId;
            if (currentId == stopAt) break;
            if (trl.PreviousFileId >= currentId)
                throw new BTDBException("Transaction-log predecessor must have a lower file ID.");
            currentId = trl.PreviousFileId;
        }
        return nextId;
    }

    uint LinkTransactionLogFileIds(uint latestTrLogFileId)
    {
        var nextId = 0u;
        var currentId = latestTrLogFileId;
        while (currentId != 0)
        {
            var fileInfo = _fileCollection.FileInfoByIdx(currentId);

            var fileTransactionLog = fileInfo as IFileTransactionLog;
            if (fileTransactionLog == null)
            {
                _missingSomeTrlFiles = currentId;
                break;
            }

            fileTransactionLog.NextFileId = nextId;
            nextId = currentId;
            // A successor always gets a higher ID than its predecessor; a damaged link could otherwise loop forever.
            if (fileTransactionLog.PreviousFileId >= currentId)
                throw new BTDBException("Transaction-log predecessor must have a lower file ID.");
            currentId = fileTransactionLog.PreviousFileId;
        }

        return nextId;
    }

    /// <summary>Lets readers that are still finishing end before <see cref="Dispose"/>, which throws while a transaction
    /// runs. From now on starting one throws <see cref="ObjectDisposedException"/>. Returns false when some still run
    /// after <paramref name="timeout"/>. Only <see cref="Dispose"/> may follow.</summary>
    public async Task<bool> DrainTransactionsAsync(TimeSpan timeout)
    {
        _compactorScheduler?.RemoveCompactAction(this);
        _disposed = true;
        var started = Stopwatch.GetTimestamp();
        for (var delay = 1; IsRead() || Transactions().Any(); delay = Math.Min(delay * 2, 50))
        {
            if (Stopwatch.GetElapsedTime(started) >= timeout) return false;
            await Task.Delay(delay).ConfigureAwait(false);
        }
        return true;

        // A reader holds its root from before it is listed among the transactions, and is listed a little longer.
        bool IsRead()
        {
            lock (_writeLock)
            {
                if (_writingTransaction != null) return true;
                if (!_rootReleased) PublishBatchUnsafe();
                for (var root = _listHead; root != null; root = root.Next)
                    if (!_rootReleased && ReferenceEquals(root, _lastCommitted) ? root.IsShared : !root.ShouldBeDisposed)
                        return true;
                return false;
            }
        }
    }

    public void Dispose()
    {
        _compactorScheduler?.RemoveCompactAction(this);
        lock (_writeLock)
        {
            if (_writingTransaction != null)
                throw new BTDBException("Cannot dispose KeyValueDB when writing transaction still running");
            while (_writeWaitingQueue.Count > 0)
            {
                _writeWaitingQueue.Dequeue().Completion.TrySetCanceled();
            }

            // Once only: this throws below while readers run, and may be called again when they ended.
            if (!_rootReleased)
            {
                PublishBatchUnsafe();
                _disposed = true;
                _lastCommitted.Dereference();
                _rootReleased = true;
            }
            FreeWaitingToDisposeUnsafe();
        }

        if (_writerWithTransactionLog.Controller != null && !_logClosed)
        {
            // Replication reopens the exact committed end without a local shutdown marker.
            // After a failed write the log tail is left as it is, recovery on the next open decides about it.
            if (!IsReplication && _writeFailure == null)
            {
                if (_transactionLogSizeStrategy != null)
                    EnsureTransactionLogCommandFits(1);
                _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.TemporaryEndOfFile);
            }
            _writerWithTransactionLog.Flush();
            _fileWithTransactionLog!.HardFlushTruncateSwitchToDisposedMode();
            _logClosed = true;
        }

        if (Transactions().Any())
        {
            throw new BTDBException("Cannot dispose KeyValueDB when transactions still running");
        }
    }

    public bool DurableTransactions { get; set; }

    // Reference the last published BTree without publishing or replaying a pending batch.
    public IRootNodeInternal ReferenceAndGetLastCommitted()
    {
        while (true)
        {
            var node = _lastCommitted;
            // Memory barrier inside next statement
            if (!node.Reference())
            {
                return node;
            }
            // Released for good, not replaced by a newer one.
            ObjectDisposedException.ThrowIf(_disposed, this);
        }
    }

    bool IKeyValueDBInternal.TransactionLogsWaitForKeyIndex
    {
        get => _transactionLogsWaitForKeyIndex;
        set => _transactionLogsWaitForKeyIndex = value;
    }

    bool IKeyValueDBInternal.MarkAsUnknown(IEnumerable<uint> fileIds)
    {
        return MarkAsUnknown(fileIds);
    }

    IFileCollectionWithFileInfos IKeyValueDBInternal.FileCollection => FileCollection;

    bool IKeyValueDBInternal.ContainsValuesAndDoesNotTouchGeneration(uint fileKey, long dontTouchGeneration)
    {
        return ContainsValuesAndDoesNotTouchGeneration(fileKey, dontTouchGeneration);
    }

    public IFileCollectionWithFileInfos FileCollection => _fileCollection;

    bool IKeyValueDBInternal.AreAllTransactionsBeforeFinished(long transactionId)
    {
        return AreAllTransactionsBeforeFinished(transactionId);
    }

    public IRootNodeInternal ReferenceAndGetOldestRoot()
    {
        while (true)
        {
            var oldestRoot = _lastCommitted;
            var usedTransaction = _listHead;
            while (usedTransaction != null)
            {
                if (!usedTransaction.ShouldBeDisposed)
                {
                    if (unchecked(usedTransaction.TransactionId - oldestRoot.TransactionId) < 0)
                    {
                        oldestRoot = usedTransaction;
                    }
                }

                usedTransaction = usedTransaction.Next;
            }

            // Memory barrier inside next statement
            if (!oldestRoot.Reference())
            {
                return oldestRoot;
            }
            ObjectDisposedException.ThrowIf(_disposed, this);
        }
    }

    public IKeyValueDBTransaction StartTransaction()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_requireExplicitTransactions)
            throw new InvalidOperationException("Use StartReadOnlyTransaction or StartWritingTransaction.");
        return StartReader(false);
    }

    IKeyValueDBTransaction StartReader(bool readOnly)
    {
        while (true)
        {
            // In the loop: once the database released its root, no later one can be referenced.
            ObjectDisposedException.ThrowIf(_disposed, this);
            var node = _lastCommitted;
            // Memory barrier inside next statement
            if (!node.Reference())
            {
                var tr = new BTreeKeyValueDBTransaction(this, node, false, readOnly);
                _transactions.TryAdd(tr, new());
                // Who closes the database sets the flag and then looks at the list: one of the two sees the other.
                if (_disposed)
                {
                    tr.Dispose();
                    throw new ObjectDisposedException(GetType().FullName);
                }
                return tr;
            }
        }
    }

    /// <summary>
    /// Finish the batch immediately if idle, or after the current writer commits or rolls back, before granting
    /// the next queued writer. This request does not wait for that writer and does not commit it on its behalf.
    /// </summary>
    public void FinishTransactionBatchAfterCurrentTransaction()
    {
        lock (_writeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_writingTransaction != null)
            {
                if (_batchRoot != null) _finishBatchAfterCurrentTransaction = true;
                return;
            }
            PublishBatchUnsafe();
        }
    }

    void RememberBatchMetadata(IRootNode root)
    {
        _batchCommitUlong = root.CommitUlong;
        Array.Resize(ref _batchUlongs, (int)root.GetUlongCount());
        for (var i = 0; i < _batchUlongs.Length; i++)
            _batchUlongs[i] = root.GetUlong((uint)i);
    }

    void WriteBatchUlongsDiff(IRootNode root)
    {
        for (var i = 0u; i < Math.Max(root.GetUlongCount(), (uint)_batchUlongs.Length); i++)
        {
            var delta = unchecked(root.GetUlong(i) - (i < _batchUlongs.Length ? _batchUlongs[i] : 0));
            if (delta == 0) continue;
            if (_transactionLogSizeStrategy != null)
                EnsureTransactionLogCommandFits(1L + PackUnpack.LengthVUInt(i) + PackUnpack.LengthVUInt(delta));
            _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.DeltaUlongs);
            _writerWithTransactionLog.WriteVUInt32(i);
            _writerWithTransactionLog.WriteVUInt64(delta);
        }
    }

    void PublishRootUnsafe(IRootNode root)
    {
        root.TransactionId = Math.Max(root.TransactionId, _lastCommitted.TransactionId + 1);
        root.Commit();
        _lastCommitted.Dereference();
        root.Next = _listHead;
        _listHead = root;
        _lastCommitted = root;
        _batchHasCommits = false;
    }

    void PublishBatchUnsafe()
    {
        if (_batchRoot == null) return;
        System.Diagnostics.Debug.Assert(_writingTransaction == null);
        if (_batchHasCommits)
            PublishRootUnsafe(_batchRoot);
        else
            _batchRoot.Dispose();
        _batchRoot = null;
    }

    void PublishReplayedBatchUnsafe()
    {
        // A private snapshot lets the startup decoder dispose intermediate roots without touching reader pins.
        var restored = _lastCommitted.Snapshot();
        IRootNode? next = null;
        try
        {
            var files = new List<uint>();
            var fileId = _batchEndFileId;
            while (fileId != 0)
            {
                files.Add(fileId);
                if (fileId == restored.TrLogFileId) break;
                fileId = ((IFileTransactionLog)_fileCollection.FileInfoByIdx(fileId)).PreviousFileId;
            }
            if (restored.TrLogFileId != 0 && fileId == 0)
                throw new BTDBException("Missing transaction log while rebuilding transaction batch");
            // RandomRead copies into one reusable buffer; an active writer may remap the underlying file.
            FileCollectionFileReader? replayReader = null;
            for (var i = files.Count - 1; i >= 0; i--)
            {
                fileId = files[i];
                var offset = fileId == restored.TrLogFileId ? restored.TrLogOffset : 0;
                var endOffset = fileId == _batchEndFileId ? _batchEndOffset : uint.MaxValue;
                var file = FileCollection.GetFile(fileId)!;
                if (replayReader == null)
                    replayReader = new FileCollectionFileReader(file, offset, endOffset);
                else
                    replayReader.Restart(file, offset, endOffset);
                LoadTransactionLogCore(fileId, offset, null, ref restored, ref next, endOffset, replayReader);
            }
            if (next != null || restored.TrLogFileId != _batchEndFileId || restored.TrLogOffset != _batchEndOffset)
                throw new BTDBException("Incomplete transaction log while rebuilding transaction batch");
            PublishRootUnsafe(restored);
            restored = null!;
        }
        finally
        {
            restored?.Dispose();
            next?.Dispose();
        }
    }

    async ValueTask IKeyValueDBInternal.FlushTransactionLog()
    {
        lock (_writeLock)
        {
            if (_writingTransaction == null)
            {
                HardFlushTransactionLog();
                return;
            }
        }
        using var transaction = await StartWritingTransactionCore(false, default).ConfigureAwait(false);
        HardFlushTransactionLog();
    }

    // The current transaction log file and the offset up to which it is durable, packed so readers that do not take
    // the write lock see a consistent pair. Earlier logs became durable when the next one started.
    long _durableTransactionLog;

    void HardFlushCurrentTransactionLog()
    {
        var position = (uint)_writerWithTransactionLog.GetCurrentPosition();
        _fileWithTransactionLog!.HardFlush();
        Volatile.Write(ref _durableTransactionLog, ((long)_fileIdWithTransactionLog << 32) | position);
    }

    bool IsDurable(IRootNode root)
    {
        var durable = Volatile.Read(ref _durableTransactionLog);
        return root.TrLogFileId != _fileIdWithTransactionLog ||
               (uint)(durable >> 32) == root.TrLogFileId && root.TrLogOffset <= (uint)durable;
    }

    void HardFlushTransactionLog()
    {
        if (_fileWithTransactionLog == null) return;
        _writerWithTransactionLog.Flush();
        HardFlushCurrentTransactionLog();
        // HardFlush may invalidate the appender's buffer.
        _writerWithTransactionLog = new(_fileWithTransactionLog.GetAppenderWriter());
    }

    class DisposedValue
    {
        internal bool Disposed = false;
    }

    readonly ConditionalWeakTable<IKeyValueDBTransaction, DisposedValue> _transactions = new();

    public IKeyValueDBTransaction StartReadOnlyTransaction() => StartReader(true);

    public ValueTask<IKeyValueDBTransaction> StartWritingTransaction(bool inBatch = false) =>
        StartWritingTransaction(inBatch, default);

    public ValueTask<IKeyValueDBTransaction> StartWritingTransaction(bool inBatch, CancellationToken cancellationToken) =>
        StartWritingTransactionCore(inBatch, cancellationToken);

    ValueTask<IKeyValueDBTransaction> StartWritingTransactionCore(bool inBatch,
        CancellationToken cancellationToken)
    {
        lock (_writeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            cancellationToken.ThrowIfCancellationRequested();
            if (_writingTransaction == null)
            {
                var tr = NewWritingTransactionUnsafe(inBatch);
                _transactions.TryAdd(tr, new());
                return new(tr);
            }

            var tcs = new TaskCompletionSource<IKeyValueDBTransaction>(TaskCreationOptions
                .RunContinuationsAsynchronously);
            _writeWaitingQueue.Enqueue((tcs, inBatch));
            return cancellationToken.CanBeCanceled ? WaitForQueuedWriter(tcs, cancellationToken) : new(tcs.Task);
        }
    }

    static async ValueTask<IKeyValueDBTransaction> WaitForQueuedWriter(
        TaskCompletionSource<IKeyValueDBTransaction> completion, CancellationToken cancellationToken)
    {
        using var registration = cancellationToken.UnsafeRegister(static state =>
            ((TaskCompletionSource<IKeyValueDBTransaction>)state!).TrySetCanceled(), completion);
        return await completion.Task.ConfigureAwait(false);
    }

    public async ValueTask<IKeyValueDBTransaction> StartWritingTransaction(ulong eventId, bool inBatch = false)
    {
        var transaction = await StartWritingTransactionCore(inBatch, default).ConfigureAwait(false);
        try
        {
            transaction.SetCommitUlong(eventId);
            return transaction;
        }
        catch
        {
            transaction.Dispose();
            throw;
        }
    }

    public string CalcStats()
    {
        var oldestRoot = (IRootNode)ReferenceAndGetOldestRoot();
        var lastCommitted = (IRootNode)ReferenceAndGetLastCommitted();
        try
        {
            var sb = new StringBuilder(
                $"KeyValueCount:{lastCommitted.GetCount()}\nFileCount:{FileCollection.GetCount()}\n");
            if (!IsReplication) sb.Append($"FileGeneration:{FileCollection.LastFileGeneration}\n");
            sb.Append(
                $"LastTrId:{lastCommitted.TransactionId},TRL:{lastCommitted.TrLogFileId},ComUlong:{lastCommitted.CommitUlong}\n");
            sb.Append(
                $"OldestTrId:{oldestRoot.TransactionId},TRL:{oldestRoot.TrLogFileId},ComUlong:{oldestRoot.CommitUlong}\n");
            if (IsReplication)
            {
                foreach (var (id, type) in _fileCollection.FileTypes)
                    sb.AppendFormat("{0} Size:{1} Type:{2}\n", id, FileCollection.GetSize(id), type);
            }
            else foreach (var file in _fileCollection.FileInfos)
            {
                sb.AppendFormat("{0} Size:{1} Type:{2} Gen:{3}\n", file.Key, FileCollection.GetSize(file.Key),
                    file.Value.FileType, file.Value.Generation);
            }

            return sb.ToString();
        }
        finally
        {
            DereferenceRootNodeInternal(oldestRoot);
            DereferenceRootNodeInternal(lastCommitted);
        }
    }

    public (ulong AllocSize, ulong AllocCount, ulong DeallocSize, ulong DeallocCount) GetNativeMemoryStats()
    {
        return _allocator.GetStats();
    }

    internal Func<CancellationToken, ValueTask>? CompactorStartAction { get; set; }
    Func<CancellationToken, ValueTask>? IKeyValueDBInternal.CompactorStartAction => CompactorStartAction;

    /// <summary>Capture the published local root for KVI export. The caller must establish its canonical validity.
    /// Dispose before closing the database. Pending batches are not published by this call.</summary>
    public KeyIndexSnapshot CaptureKeyIndexSnapshot(CancellationToken cancellation = default)
    {
        lock (_writeLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var root = (IRootNode)ReferenceAndGetLastCommitted();
            try { return new KeyIndexSnapshot(this, root, cancellation); }
            catch
            {
                DereferenceRoot(root);
                throw;
            }
        }
    }

    public ValueTask<bool> Compact(CancellationToken cancellation)
    {
        if (_readOnly) throw new BTDBException("Database opened in readonly mode");
        return IsReplication
            ? CompactReplicationAsync(cancellation)
            : new Compactor(this, cancellation).Run();
    }

    async ValueTask<bool> CompactReplicationAsync(CancellationToken cancellation)
    {
        await _replicationCompactionLock!.WaitAsync(cancellation).ConfigureAwait(false);
        try { return await new ReplicationCompactor(this, cancellation).Run().ConfigureAwait(false); }
        finally { _replicationCompactionLock.Release(); }
    }

    public void CreateKvi(CancellationToken cancellation)
    {
        if (IsReplication)
            throw new NotSupportedException("Replication publishes KVI through snapshot export, not local KVI creation.");
        if (_readOnly) throw new BTDBException("Database opened in readonly mode");
        // Keep the key index that preserved history starts from, as compaction does.
        var preserveKeyIndexGeneration =
            CalculatePreserveKeyIndexGeneration(CalculatePreserveKeyIndexKeyFromKeyIndexInfos(BuildKeyIndexInfos()));
        if (ReferenceDurableLastCommitted() is not { } root)
        {
            Logger?.LogWarning("CreateKvi skipped: a writing transaction holds the transaction log, which is not durable " +
                               "up to the last commit yet.");
            return;
        }

        CreateIndexFile(cancellation, preserveKeyIndexGeneration, root);
    }

    public IKeyValueDBLogger? Logger { get; set; }

    public uint CompactorRamLimitInMb { get; set; }

    public ulong? PreserveHistoryUpToCommitUlong
    {
        get
        {
            var preserveHistoryUpToCommitUlong = (ulong)Interlocked.Read(ref _preserveHistoryUpToCommitUlong);
            return preserveHistoryUpToCommitUlong == ulong.MaxValue
                ? null
                : (ulong?)preserveHistoryUpToCommitUlong;
        }
        set
        {
            if (_fileCollection is LazyFileCollectionWithFileInfos && value.HasValue)
                throw new InvalidOperationException("History retention requires a synchronous BTreeKeyValueDB constructor.");
            Interlocked.Exchange(ref _preserveHistoryUpToCommitUlong, (long)(value ?? ulong.MaxValue));
        }
    }

    internal IRootNode MakeWritableTransaction(BTreeKeyValueDBTransaction keyValueDBTransaction,
        IRootNode btreeRoot)
    {
        lock (_writeLock)
        {
            if (_readOnly) throw new BTDBException("Database opened in readonly mode");
            ThrowIfWritingFailedUnsafe();
            if (_writingTransaction != null)
                throw new BTDBTransactionRetryException("Another writing transaction already running");
            if (_lastCommitted != btreeRoot)
                throw new BTDBTransactionRetryException("Another writing transaction already finished");
            PublishBatchUnsafe();
            if (_lastCommitted != btreeRoot)
                throw new BTDBTransactionRetryException("A transaction batch was published");
            _writingTransaction = keyValueDBTransaction;
            var result = _lastCommitted.CreateWritableTransaction();
            btreeRoot.Dereference();
            return result;
        }
    }

    internal void CommitFromCompactor(IRootNode root)
    {
        lock (_writeLock)
        {
            _writingTransaction = null;
            _lastCommitted.Dereference();

            _lastCommitted = root;
            root.Next = _listHead;
            _listHead = root;
            root.Commit();
            TryDequeWaiterForWritingTransaction();
        }
    }

    internal void CommitWritingTransaction(IRootNode root, bool temporaryCloseTransactionLog)
    {
        try
        {
            var batching = ReferenceEquals(root, _batchRoot);
            ulong deltaUlong;
            var commitWritten = false;
            try
            {
                if (batching)
                    WriteBatchUlongsDiff(root);
                else
                    WriteUlongsDiff(root, _lastCommitted);
                deltaUlong = unchecked(root.CommitUlong - (batching ? _batchCommitUlong : _lastCommitted.CommitUlong));
                if (_transactionLogSizeStrategy != null)
                    EnsureTransactionLogCommandFits(1L + (deltaUlong != 0 ? PackUnpack.LengthVUInt(deltaUlong) : 0));
                commitWritten = true;
                if (deltaUlong != 0)
                {
                    _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.CommitWithDeltaUlong);
                    _writerWithTransactionLog.WriteVUInt64(deltaUlong);
                }
                else
                {
                    _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.Commit);
                }

                _writerWithTransactionLog.Flush();
                if (DurableTransactions)
                {
                    HardFlushCurrentTransactionLog();
                    // Reinitialize MemWriter because its content could be invalid due to HardFlush
                    _writerWithTransactionLog = new(_fileWithTransactionLog.GetAppenderWriter());
                }

                UpdateTransactionLogInBTreeRoot(root);
                // Replication reopens a tail ending exactly at its last commit and keeps history in canonical storage;
                // a temporary close marker would only add bytes to the replicated stream.
                if (temporaryCloseTransactionLog && !IsReplication)
                {
                    if (_transactionLogSizeStrategy != null)
                        EnsureTransactionLogCommandFits(1);
                    _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.TemporaryEndOfFile);
                    _writerWithTransactionLog.Flush();
                    HardFlushCurrentTransactionLog();
                    // Reinitialize MemWriter because its content could be invalid due to HardFlush
                    _writerWithTransactionLog = new(_fileWithTransactionLog.GetAppenderWriter());
                }
            }
            catch (Exception ex)
            {
                var failedRoot = root;
                root = null;
                if (commitWritten)
                    AbandonFailedCommit(failedRoot, batching, ex);
                else
                    RevertFailedCommit(failedRoot);
                throw;
            }

            lock (_writeLock)
            {
                _writingTransaction = null;
                if (deltaUlong == 0) _transactionLogCapture?.CommitNonApplication(root.TrLogFileId, root.TrLogOffset);
                if (batching)
                {
                    _batchHasCommits = true;
                    _batchEndFileId = root.TrLogFileId;
                    _batchEndOffset = root.TrLogOffset;
                    RememberBatchMetadata(root);
                    var batchCommitRoot = root;
                    root = null;
                    _transactionLogCapture?.Complete(batchCommitRoot.TrLogFileId, batchCommitRoot.TrLogOffset);
                    TryDequeWaiterForWritingTransaction();
                    return;
                }
                _lastCommitted.Dereference();

                _lastCommitted = root;
                root.Next = _listHead;
                _listHead = root;
                root.Commit();
                var committedRoot = root;
                root = null;
                _transactionLogCapture?.Complete(committedRoot.TrLogFileId, committedRoot.TrLogOffset);
                TryDequeWaiterForWritingTransaction();
            }
        }
        finally
        {
            root?.Dispose();
        }
    }

    // Nothing of the commit itself reached the transaction log, so the transaction can still be rolled back
    void RevertFailedCommit(IRootNode root)
    {
        try
        {
            RevertWritingTransaction(root, false);
        }
        catch (Exception) when (_writeFailure != null)
        {
            // The original commit exception is more useful, the rollback failure is kept in _writeFailure
        }
    }

    // The commit command could have reached the transaction log, so its outcome after reopening is unknown
    void AbandonFailedCommit(IRootNode root, bool batching, Exception exception)
    {
        lock (_writeLock)
        {
            _writeFailure ??= exception;
            if (batching)
            {
                _batchRoot = null;
                _batchHasCommits = false;
            }

            root.Dispose();
            _writingTransaction = null;
            TryDequeWaiterForWritingTransaction();
        }
    }

    void ThrowIfWritingFailedUnsafe()
    {
        if (_writeFailure != null) throw CreateWritingFailedException();
    }

    BTDBException CreateWritingFailedException() =>
        new("Writing is disabled because an earlier commit or rollback failed to write the transaction log; " +
            "reopen the database", _writeFailure);

    void WriteUlongsDiff(IRootNode newArray, IRootNode oldArray)
    {
        var newCount = newArray.GetUlongCount();
        var oldCount = oldArray.GetUlongCount();
        var maxCount = Math.Max(newCount, oldCount);
        for (var i = 0u; i < maxCount; i++)
        {
            var oldValue = i < oldCount ? oldArray.GetUlong(i) : 0;
            var newValue = i < newCount ? newArray.GetUlong(i) : 0;
            var deltaUlong = unchecked(newValue - oldValue);
            if (deltaUlong != 0)
            {
                if (_transactionLogSizeStrategy != null)
                    EnsureTransactionLogCommandFits(1L + PackUnpack.LengthVUInt(i) + PackUnpack.LengthVUInt(deltaUlong));
                _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.DeltaUlongs);
                _writerWithTransactionLog.WriteVUInt32(i);
                _writerWithTransactionLog.WriteVUInt64(deltaUlong);
            }
        }
    }

    void UpdateTransactionLogInBTreeRoot(IRootNode root)
    {
        if (root.TrLogFileId != _fileIdWithTransactionLog && root.TrLogFileId != 0)
        {
            _compactorScheduler?.AdviceRunning(this, false);
        }

        root.TrLogFileId = _fileIdWithTransactionLog;
        if (_writerWithTransactionLog.Controller != null)
        {
            root.TrLogOffset = (uint)_writerWithTransactionLog.GetCurrentPosition();
        }
        else
        {
            root.TrLogOffset = 0;
        }
    }

    void TryDequeWaiterForWritingTransaction()
    {
        if (_finishBatchAfterCurrentTransaction)
        {
            _finishBatchAfterCurrentTransaction = false;
            PublishBatchUnsafe();
        }
        FreeWaitingToDisposeUnsafe();
        if (_writeFailure != null)
        {
            while (_writeWaitingQueue.Count != 0)
                _writeWaitingQueue.Dequeue().Completion.TrySetException(CreateWritingFailedException());
            return;
        }

        while (_writeWaitingQueue.Count != 0)
        {
            var (completion, inBatch) = _writeWaitingQueue.Dequeue();
            if (completion.Task.IsCompleted) continue;
            var tr = NewWritingTransactionUnsafe(inBatch);
            _transactions.TryAdd(tr, new());
            if (!completion.TrySetResult(tr)) tr.Dispose();
            return;
        }
    }

    void TryFreeWaitingToDispose()
    {
        var taken = false;
        try
        {
            Monitor.TryEnter(_writeLock, ref taken);
            if (taken && _writingTransaction == null)
            {
                FreeWaitingToDisposeUnsafe();
            }
        }
        finally
        {
            if (taken)
                Monitor.Exit(_writeLock);
        }
    }

    BTreeKeyValueDBTransaction NewWritingTransactionUnsafe(bool inBatch)
    {
        if (_readOnly) throw new BTDBException("Database opened in readonly mode");
        ThrowIfWritingFailedUnsafe();
        if (!inBatch) PublishBatchUnsafe();
        FreeWaitingToDisposeUnsafe();
        var newTransactionRoot = _batchRoot ?? _lastCommitted.CreateWritableTransaction();
        if (_batchRoot != null)
            newTransactionRoot.TransactionId = Math.Max(newTransactionRoot.TransactionId + 1, _lastCommitted.TransactionId + 1);
        if (inBatch && _batchRoot == null)
        {
            _batchRoot = newTransactionRoot;
            RememberBatchMetadata(newTransactionRoot);
        }
        try
        {
            var tr = new BTreeKeyValueDBTransaction(this, newTransactionRoot, true, false);
            _writingTransaction = tr;
            return tr;
        }
        catch
        {
            newTransactionRoot.Dispose();
            throw;
        }
    }

    void FreeWaitingToDisposeUnsafe()
    {
        while (_listHead is { ShouldBeDisposed: true })
        {
            _listHead.Dispose();
            _listHead = _listHead.Next;
        }

        var cur = _listHead;
        var next = cur?.Next;
        while (next != null)
        {
            if (next.ShouldBeDisposed)
            {
                cur.Next = next.Next;
                next.Dispose();
            }
            else
            {
                cur = next;
            }

            next = next.Next;
        }
    }

    internal void RevertWritingTransaction(IRootNode writtenToTransactionLog, bool nothingWrittenToTransactionLog)
    {
        lock (_writeLock)
        {
            Exception? failure = null;
            if (!nothingWrittenToTransactionLog && _writeFailure == null)
            {
                try
                {
                    _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.Rollback);
                    if (_transactionLogCapture != null)
                    {
                        _writerWithTransactionLog.Flush();
                        _transactionLogCapture.Complete(_fileIdWithTransactionLog,
                            checked((uint)_writerWithTransactionLog.GetCurrentPosition()));
                    }
                }
                catch (Exception ex)
                {
                    failure = ex;
                    _writeFailure = ex;
                }
            }

            if (ReferenceEquals(writtenToTransactionLog, _batchRoot))
            {
                if (!nothingWrittenToTransactionLog)
                {
                    try
                    {
                        // The mutable root includes the failed transaction. Rebuild only the committed prefix.
                        if (_batchHasCommits && _writeFailure == null) PublishReplayedBatchUnsafe();
                    }
                    finally
                    {
                        _batchRoot = null;
                        _batchHasCommits = false;
                        writtenToTransactionLog.Dispose();
                    }
                }
            }
            else
                writtenToTransactionLog.Dispose();
            _writingTransaction = null;
            if (!nothingWrittenToTransactionLog && _batchRoot == null && _writeFailure == null)
                UpdateTransactionLogInBTreeRoot(_lastCommitted);
            TryDequeWaiterForWritingTransaction();
            if (failure != null)
                throw new BTDBException("Rollback could not be written to the transaction log", failure);
        }
    }

    internal void WriteStartTransaction()
    {
        if (_fileIdWithTransactionLog == 0)
        {
            WriteStartOfNewTransactionLogFile();
        }
        else
        {
            if (_writerWithTransactionLog.Controller == null)
            {
                _fileWithTransactionLog = FileCollection.GetFile(_fileIdWithTransactionLog);
                _writerWithTransactionLog = new(_fileWithTransactionLog!.GetAppenderWriter());
            }

            if (_writerWithTransactionLog.GetCurrentPosition() >= MaxTrLogFileSize ||
                (_fileCollection is LazyFileCollectionWithFileInfos replicatedFiles &&
                 replicatedFiles.IsLegacyTransactionLog(_fileIdWithTransactionLog)))
            {
                WriteStartOfNewTransactionLogFile();
            }
        }

        if (_transactionLogSizeStrategy != null)
            EnsureTransactionLogCommandFits(MagicStartOfTransaction.Length);
        // StartTransaction command is included in MagicStartOfTransaction
        _writerWithTransactionLog.WriteByteArrayRaw(MagicStartOfTransaction);
    }

    TransactionLogSizeLimits GetTransactionLogLimits(uint fileId)
    {
        var limits = _transactionLogSizeStrategy!.GetLimits(fileId);
        if (limits.SoftLimit < 1024 || limits.SoftLimit > limits.HardLimit || limits.HardLimit == uint.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(KeyValueDBOptions.TransactionLogSizeStrategy),
                limits, "Expected 1024 <= SoftLimit <= HardLimit < uint.MaxValue.");
        return limits;
    }

    void EnsureTransactionLogCommandFits(long commandSize)
    {
        if (_transactionLogSizeStrategy == null) return;
        // Keep space for rollback and a subsequent permanent/temporary end marker.
        if (_writerWithTransactionLog.GetCurrentPosition() + commandSize + 2 <= _hardTrLogFileSize) return;
        WriteStartOfNewTransactionLogFile();
        if (_writerWithTransactionLog.GetCurrentPosition() + commandSize + 2 > _hardTrLogFileSize)
            throw new BTDBException("The transaction log command does not fit the destination TRL hard limit.");
    }

    void WriteStartOfNewTransactionLogFile()
    {
        IFileCollectionFile? nextFile = null;
        TransactionLogSizeLimits nextLimits = default;
        if (_fileCollection is LazyFileCollectionWithFileInfos replicatedFiles)
        {
            var previous = _fileIdWithTransactionLog != 0
                ? _fileIdWithTransactionLog : _fileIdWithPreviousTransactionLog;
            var nextId = replicatedFiles.NextTransactionLogFileId(previous);
            // Validate before allocating: a rejected size policy must not consume the deterministic successor ID.
            if (_transactionLogSizeStrategy != null) nextLimits = GetTransactionLogLimits(nextId);
            nextFile = replicatedFiles.CreateTransactionLogFile(nextId);
        }
        else if (_transactionLogSizeStrategy != null)
        {
            // Validate the new file's policy before closing the current log or writing a new header.
            nextFile = FileCollection.AddFile("trl");
            try
            {
                nextLimits = GetTransactionLogLimits(nextFile.Index);
            }
            catch
            {
                nextFile.Remove();
                throw;
            }
        }
        if (_writerWithTransactionLog.Controller != null)
        {
            // Replication follows the successor's PreviousFileId and the canonical link; the file ends at its last
            // complete command, so an end marker would only add a byte to the replicated stream.
            if (!IsReplication) _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.EndOfFile);
            _writerWithTransactionLog.Flush();
            _fileWithTransactionLog!.HardFlushTruncateSwitchToReadOnlyMode();
            _fileIdWithPreviousTransactionLog = _fileIdWithTransactionLog;
        }

        _fileWithTransactionLog = nextFile ?? FileCollection.AddFile("trl");
        if (_transactionLogSizeStrategy != null)
            (_maxTrLogFileSize, _hardTrLogFileSize) = nextLimits;
        Logger?.TransactionLogCreated(_fileWithTransactionLog.Index);
        _fileIdWithTransactionLog = _fileWithTransactionLog.Index;
        var transactionLog = new FileTransactionLog(IsReplication ? 0 : FileCollection.NextGeneration(), FileCollection.Guid,
            _fileIdWithPreviousTransactionLog);
        _writerWithTransactionLog = new(_fileWithTransactionLog.GetAppenderWriter());
        transactionLog.WriteHeader(ref _writerWithTransactionLog);
        _writerWithTransactionLog.Flush();
        FileCollection.SetInfo(_fileIdWithTransactionLog, transactionLog);
        _transactionLogCapture?.RetainFrom(_fileIdWithTransactionLog);
        AdjustFileSize();
    }

    public void WriteCreateOrUpdateCommand(in ReadOnlySpan<byte> keyPrefix, in ReadOnlySpan<byte> keySuffix,
        in ReadOnlySpan<byte> value,
        in Span<byte> trueValue)
    {
        var trlPos = _writerWithTransactionLog.GetCurrentPosition();
        if (_transactionLogSizeStrategy == null && trlPos > 256 && trlPos + keyPrefix.Length + keySuffix.Length + 16 + value.Length > MaxTrLogFileSize)
        {
            WriteStartOfNewTransactionLogFile();
        }

        if (_transactionLogSizeStrategy != null)
            EnsureTransactionLogCommandFits(1L + PackUnpack.LengthVInt(keyPrefix.Length + keySuffix.Length) +
                PackUnpack.LengthVInt(value.Length) + keyPrefix.Length + keySuffix.Length + value.Length);
        _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.CreateOrUpdate);
        _writerWithTransactionLog.WriteVInt32(keyPrefix.Length + keySuffix.Length);
        _writerWithTransactionLog.WriteVInt32(value.Length);
        _writerWithTransactionLog.WriteBlock(keyPrefix);
        _writerWithTransactionLog.WriteBlock(keySuffix);
        if (value.Length != 0)
        {
            if (value.Length <= MaxValueSizeInlineInMemory)
            {
                trueValue[4] = (byte)value.Length;
                Unsafe.WriteUnaligned(ref MemoryMarshal.GetReference(trueValue), 0);
                value.CopyTo(trueValue.Slice(5));
            }
            else
            {
                Unsafe.WriteUnaligned(ref MemoryMarshal.GetReference(trueValue), _fileIdWithTransactionLog);
                var valueOfs = (uint)_writerWithTransactionLog.GetCurrentPosition();
                Unsafe.WriteUnaligned(
                    ref Unsafe.AddByteOffset(ref MemoryMarshal.GetReference(trueValue), (IntPtr)4), valueOfs);
                Unsafe.WriteUnaligned(
                    ref Unsafe.AddByteOffset(ref MemoryMarshal.GetReference(trueValue), (IntPtr)8), value.Length);
            }

            _writerWithTransactionLog.WriteBlock(value);
        }
        else
        {
            trueValue.Clear();
        }
    }

    public void WriteUpdateKeySuffixCommand(in ReadOnlySpan<byte> key, uint prefixLen)
    {
        var trlPos = _writerWithTransactionLog.GetCurrentPosition();
        if (_transactionLogSizeStrategy == null && trlPos > 256 && trlPos + key.Length + 16 > MaxTrLogFileSize)
        {
            WriteStartOfNewTransactionLogFile();
        }

        if (_transactionLogSizeStrategy != null)
            EnsureTransactionLogCommandFits(1L + PackUnpack.LengthVUInt(prefixLen) +
                PackUnpack.LengthVUInt((uint)key.Length) + key.Length);
        _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.UpdateKeySuffix);
        _writerWithTransactionLog.WriteVUInt32(prefixLen);
        _writerWithTransactionLog.WriteVUInt32((uint)key.Length);
        _writerWithTransactionLog.WriteBlock(key);
    }

    public uint CalcValueSize(uint valueFileId, uint valueOfs, int valueSize)
    {
        if (valueFileId == 0)
        {
            return valueOfs & 0xff;
        }

        return (uint)Math.Abs(valueSize);
    }

    public ReadOnlySpan<byte> ReadValue(ReadOnlySpan<byte> trueValue)
    {
        var valueFileId = MemoryMarshal.Read<uint>(trueValue);
        if (valueFileId == 0)
        {
            var len = trueValue[4];
            return trueValue.Slice(5, len);
        }

        MemReader reader = default;
        ReadValueIntoMemReader(trueValue, ref reader);
        return reader.PeekSpanTillEof();
    }

    public void ReadValueIntoMemReader(ReadOnlySpan<byte> trueValue, ref MemReader reader)
    {
        var valueFileId = MemoryMarshal.Read<uint>(trueValue);
        if (valueFileId == 0)
        {
            var len = trueValue[4];
            var res = trueValue.Slice(5, len);
            MemReader.InitFromSpan(ref reader, res);
            return;
        }

        var valueSize = MemoryMarshal.Read<int>(trueValue[8..]);
        if (valueSize == 0)
        {
            MemReader.InitFromLen(ref reader, 0);
            return;
        }

        var valueOfs = MemoryMarshal.Read<uint>(trueValue[4..]);

        var compressed = false;
        if (valueSize < 0)
        {
            compressed = true;
            valueSize = -valueSize;
        }

        var result = MemReader.InitFromLen(ref reader, valueSize);
        var file = FileCollection.GetFile(valueFileId);
        if (file == null)
            throw new BTDBException(
                $"ReadValue({valueFileId},{valueOfs},{valueSize}) compressed: {compressed} file does not exist in {CalcStats()}");
        file.RandomRead(result, valueOfs, false);
        if (compressed)
        {
            reader = MemReader.CreateFromReadOnlyMemory(_compression.DecompressValue(result));
        }
    }

    public void WriteEraseOneCommand(in ReadOnlySpan<byte> keyPrefix, in ReadOnlySpan<byte> keySuffix)
    {
        if (_transactionLogSizeStrategy == null && _writerWithTransactionLog.GetCurrentPosition() >= MaxTrLogFileSize)
        {
            WriteStartOfNewTransactionLogFile();
        }

        if (_transactionLogSizeStrategy != null)
            EnsureTransactionLogCommandFits(1L + PackUnpack.LengthVInt(keyPrefix.Length + keySuffix.Length) +
                keyPrefix.Length + keySuffix.Length);
        _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.EraseOne);
        _writerWithTransactionLog.WriteVInt32(keyPrefix.Length + keySuffix.Length);
        _writerWithTransactionLog.WriteBlock(keyPrefix);
        _writerWithTransactionLog.WriteBlock(keySuffix);
    }

    public void WriteEraseRangeCommand(in ReadOnlySpan<byte> firstKeyPrefix, in ReadOnlySpan<byte> firstKeySuffix,
        in ReadOnlySpan<byte> secondKeyPrefix, in ReadOnlySpan<byte> secondKeySuffix)
    {
        if (_transactionLogSizeStrategy == null && _writerWithTransactionLog.GetCurrentPosition() >= MaxTrLogFileSize)
        {
            WriteStartOfNewTransactionLogFile();
        }

        if (_transactionLogSizeStrategy != null)
            EnsureTransactionLogCommandFits(1L + PackUnpack.LengthVInt(firstKeyPrefix.Length + firstKeySuffix.Length) +
                PackUnpack.LengthVInt(secondKeyPrefix.Length + secondKeySuffix.Length) + firstKeyPrefix.Length +
                firstKeySuffix.Length + secondKeyPrefix.Length + secondKeySuffix.Length);
        _writerWithTransactionLog.WriteUInt8((byte)KVCommandType.EraseRange);
        _writerWithTransactionLog.WriteVInt32(firstKeyPrefix.Length + firstKeySuffix.Length);
        _writerWithTransactionLog.WriteVInt32(secondKeyPrefix.Length + secondKeySuffix.Length);
        _writerWithTransactionLog.WriteBlock(firstKeyPrefix);
        _writerWithTransactionLog.WriteBlock(firstKeySuffix);
        _writerWithTransactionLog.WriteBlock(secondKeyPrefix);
        _writerWithTransactionLog.WriteBlock(secondKeySuffix);
    }

    volatile bool _transactionLogsWaitForKeyIndex;

    uint CreateKeyIndexFile(IRootNode root, CancellationToken cancellation, bool fullSpeed)
    {
        var file = FileCollection.AddFile("kvi");
        if (root.TrLogFileId != 0)
            FileCollection.ConcurentTemporaryTruncate(root.TrLogFileId, root.TrLogOffset);
        FileKeyIndex keyIndex;
        ulong originalSize;
        ulong elapsedMs;
        try
        {
            (keyIndex, originalSize, elapsedMs, _) = WriteKeyIndexFile(root, file.GetExclusiveAppenderWriter(),
                IsReplication ? 0 : FileCollection.NextGeneration(), cancellation, fullSpeed, null);
            file.HardFlushTruncateSwitchToDisposedMode();
        }
        catch
        {
            // Without info nothing else would remove the incomplete file until the next open
            file.Remove();
            throw;
        }

        FileCollection.SetInfo(file.Index, keyIndex);
        Logger?.KeyValueIndexCreated(file.Index, keyIndex.KeyValueCount, file.GetSize(),
            TimeSpan.FromMilliseconds(elapsedMs), originalSize);
        return file.Index;
    }

    /// <returns>Also the length written, from the header to the checksum.</returns>
    internal (FileKeyIndex Index, ulong OriginalSize, ulong ElapsedMs, ulong Length) WriteKeyIndexFile(IRootNode root,
        IMemWriter writerController, long generation,
        CancellationToken cancellation, bool fullSpeed, IReadOnlyDictionary<uint, uint>? pureValueFileIds)
    {
        var bytesPerSecondLimiter = new BytesPerSecondLimiter(fullSpeed ? 0 : CompactorWriteBytesPerSecondLimit);
        var writer = new MemWriter(writerController);
        var start = writer.GetCurrentPosition();
        var keyCount = root.GetCount();
        var compressionType = _kviCompressionStrategy.ChooseCompression((ulong)keyCount);
        var keyIndex = new FileKeyIndex(generation, FileCollection.Guid, root.TrLogFileId,
            root.TrLogOffset, keyCount, root.CommitUlong, compressionType, root.UlongsArray);
        keyIndex.WriteHeader(ref writer);
        var checksum = new KeyIndexChecksum(keyIndex);
        var compressionWriter = _kviCompressionStrategy.StartCompression(compressionType, writer);
        ulong originalSize;
        var usedFileIds = new HashSet<uint>();
        try
        {
            if (keyCount > 0)
            {
                var keyValueIterateCtx = new KeyValueIterateCtx
                    { CancellationToken = cancellation, Writer = compressionWriter };
                root.KeyValueIterate(ref keyValueIterateCtx, (ref KeyValueIterateCtx ctx) =>
                {
                    ref var writerReference = ref ctx.Writer;
                    var memberValue = ctx.CurrentValue;
                    writerReference.WriteVUInt32(ctx.PreviousCurrentCommonLength);
                    writerReference.WriteVUInt32((uint)(ctx.CurrentPrefix.Length + ctx.CurrentSuffix.Length -
                                                        ctx.PreviousCurrentCommonLength));
                    if (ctx.CurrentPrefix.Length <= ctx.PreviousCurrentCommonLength)
                    {
                        writerReference.WriteBlock(
                            ctx.CurrentSuffix.Slice((int)ctx.PreviousCurrentCommonLength - ctx.CurrentPrefix.Length));
                    }
                    else
                    {
                        writerReference.WriteBlock(ctx.CurrentPrefix.Slice((int)ctx.PreviousCurrentCommonLength));
                        writerReference.WriteBlock(ctx.CurrentSuffix);
                    }

                    var vFileId = MemoryMarshal.Read<uint>(memberValue);
                    if (vFileId > 0 && pureValueFileIds == null) usedFileIds.Add(vFileId);
                    var destinationId = vFileId;
                    if (vFileId != 0 && pureValueFileIds != null && pureValueFileIds.TryGetValue(vFileId, out var remoteId))
                        destinationId = remoteId;
                    writerReference.WriteVUInt32(destinationId);
                    if (vFileId == 0)
                    {
                        uint valueOfs;
                        int valueSize;
                        var inlineValueBuf = memberValue[5..];
                        var valueLen = memberValue[4];
                        switch (valueLen)
                        {
                            case 0:
                                valueOfs = 0;
                                valueSize = 0;
                                break;
                            case 1:
                                valueOfs = 0;
                                valueSize = 0x1000000 | (inlineValueBuf[0] << 16);
                                break;
                            case 2:
                                valueOfs = 0;
                                valueSize = 0x2000000 | (inlineValueBuf[0] << 16) | (inlineValueBuf[1] << 8);
                                break;
                            case 3:
                                valueOfs = 0;
                                valueSize = 0x3000000 | (inlineValueBuf[0] << 16) | (inlineValueBuf[1] << 8) |
                                            inlineValueBuf[2];
                                break;
                            case 4:
                                valueOfs = inlineValueBuf[3];
                                valueSize = 0x4000000 | (inlineValueBuf[0] << 16) | (inlineValueBuf[1] << 8) |
                                            inlineValueBuf[2];
                                break;
                            case 5:
                                valueOfs = inlineValueBuf[3] | ((uint)inlineValueBuf[4] << 8);
                                valueSize = 0x5000000 | (inlineValueBuf[0] << 16) | (inlineValueBuf[1] << 8) |
                                            inlineValueBuf[2];
                                break;
                            case 6:
                                valueOfs = inlineValueBuf[3] | ((uint)inlineValueBuf[4] << 8) |
                                           ((uint)inlineValueBuf[5] << 16);
                                valueSize = 0x6000000 | (inlineValueBuf[0] << 16) | (inlineValueBuf[1] << 8) |
                                            inlineValueBuf[2];
                                break;
                            case 7:
                                valueOfs = inlineValueBuf[3] | ((uint)inlineValueBuf[4] << 8) |
                                           ((uint)inlineValueBuf[5] << 16) | ((uint)inlineValueBuf[6] << 24);
                                valueSize = 0x7000000 | (inlineValueBuf[0] << 16) | (inlineValueBuf[1] << 8) |
                                            inlineValueBuf[2];
                                break;
                            default:
                                throw new ArgumentOutOfRangeException();
                        }

                        writerReference.WriteVUInt32(valueOfs);
                        writerReference.WriteVInt32(valueSize);
                        checksum.AppendKeyValue(ctx.CurrentPrefix, ctx.CurrentSuffix, destinationId, valueOfs,
                            valueSize);
                    }
                    else
                    {
                        var valueOfs = MemoryMarshal.Read<uint>(memberValue[4..]);
                        var valueSize = MemoryMarshal.Read<int>(memberValue[8..]);
                        writerReference.WriteVUInt32(valueOfs);
                        writerReference.WriteVInt32(valueSize);
                        checksum.AppendKeyValue(ctx.CurrentPrefix, ctx.CurrentSuffix, destinationId, valueOfs,
                            valueSize);
                    }

                    bytesPerSecondLimiter.Limit((ulong)writerReference.GetCurrentPosition());
                });
                compressionWriter = keyValueIterateCtx.Writer;
            }
        }
        finally
        {
            originalSize = (ulong)compressionWriter.GetCurrentPosition();
            _kviCompressionStrategy.FinishCompression(compressionType, compressionWriter, ref writer);
        }

        cancellation.ThrowIfCancellationRequested();
        writer.WriteInt32BE(EndOfIndexFileMarker);
        writer.WriteUInt64LE(checksum.Digest());
        var length = (ulong)(writer.GetCurrentPosition() - start);
        writer.Flush();
        if (!IsReplication && pureValueFileIds == null)
        {
            var trlGeneration = GetGeneration(keyIndex.TrLogFileId);
            keyIndex.UsedFilesInOlderGenerations = usedFileIds.Select(GetGenerationIgnoreMissing)
                .Where(gen => gen < trlGeneration).OrderBy(a => a).ToArray();
        }
        return (keyIndex, originalSize, bytesPerSecondLimiter.TotalTimeInMs, length);
    }

    internal bool ContainsValuesAndDoesNotTouchGeneration(uint fileId, long dontTouchGeneration)
    {
        var info = FileCollection.FileInfoByIdx(fileId);
        if (info == null) return false;
        if (info.Generation >= dontTouchGeneration) return false;
        return info.FileType is KVFileType.TransactionLog or KVFileType.PureValues;
    }

    internal MemWriter StartPureValuesFile(out uint fileId)
    {
        var fId = FileCollection.AddFile("pvl");
        fileId = fId.Index;
        var pureValues = new FilePureValues(IsReplication ? 0 : FileCollection.NextGeneration(), FileCollection.Guid);
        var writerController = fId.GetExclusiveAppenderWriter();
        FileCollection.SetInfo(fId.Index, pureValues);
        var writer = new MemWriter(writerController);
        pureValues.WriteHeader(ref writer);
        return writer;
    }

    async ValueTask<long> ReplaceBTreeValues(CancellationToken cancellation, RefDictionary<ulong, uint> newPositionMap,
        uint targetFileId)
    {
        byte[] restartKey = null;
        while (true)
        {
            var iterationTimeOut = DateTime.UtcNow + TimeSpan.FromMilliseconds(50);
            using (var tr = await StartWritingTransactionCore(false, cancellation).ConfigureAwait(false))
            {
                var newRoot = ((BTreeKeyValueDBTransaction)tr).BTreeRoot;
                var cursor = newRoot!.CreateCursor();
                if (restartKey != null)
                {
                    cursor.Find(restartKey);
                    // Everything before the restart key could be erased in the meantime
                    if (!cursor.MovePrevious()) cursor.MoveNext();
                }
                else
                {
                    cursor.MoveNext();
                }

                var ctx = default(ValueReplacerCtx);
                ctx._operationTimeout = iterationTimeOut;
                ctx._interrupted = false;
                ctx._positionMap = newPositionMap;
                ctx._targetFileId = targetFileId;
                ctx._cancellation = cancellation;
                cursor.ValueReplacer(ref ctx);
                restartKey = ctx._interruptedKey;

                cancellation.ThrowIfCancellationRequested();
                ((BTreeKeyValueDBTransaction)tr).CommitFromCompactor();
                if (!ctx._interrupted)
                {
                    return newRoot.TransactionId;
                }
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), cancellation).ConfigureAwait(false);
        }
    }

    long IKeyValueDBInternal.GetGeneration(uint fileId)
    {
        return GetGeneration(fileId);
    }

    internal bool MarkAsUnknown(IEnumerable<uint> fileIds)
    {
        var anyTRL = false;
        foreach (var fileId in fileIds)
        {
            anyTRL |= MarkFileForRemoval(fileId);
        }

        return anyTRL;
    }

    internal long GetGeneration(uint fileId)
    {
        if (fileId == 0) return -1;
        var fileInfo = FileCollection.FileInfoByIdx(fileId);
        if (fileInfo == null)
        {
            throw new ArgumentOutOfRangeException(nameof(fileId));
        }

        return fileInfo.Generation;
    }

    internal long GetGenerationIgnoreMissing(uint fileId)
    {
        if (fileId == 0) return -1;
        var fileInfo = FileCollection.FileInfoByIdx(fileId);
        if (fileInfo == null)
        {
            return -1;
        }

        return fileInfo.Generation;
    }

    internal bool AreAllTransactionsBeforeFinished(long transactionId)
    {
        var usedTransaction = _listHead;
        while (usedTransaction != null)
        {
            if (!usedTransaction.ShouldBeDisposed && usedTransaction.TransactionId - transactionId < 0)
            {
                return false;
            }

            usedTransaction = usedTransaction.Next;
        }

        return true;
    }

    internal void GatherReplicationReaderFiles(CancellationToken cancellation, ISet<uint> files)
    {
        var roots = new List<IRootNode>();
        lock (_writeLock)
        {
            for (var root = _listHead; root != null; root = root.Next)
                if (!root.Reference()) roots.Add(root);
        }
        try
        {
            var needsKeyIndexReferences = false;
            foreach (var root in roots)
            {
                if (root.TrLogFileId < _replicationKeyIndexTrlId ||
                    (root.TrLogFileId == _replicationKeyIndexTrlId &&
                     root.TrLogOffset <= _replicationKeyIndexTrlOffset))
                    needsKeyIndexReferences = true;
                // Pointer-only compaction can change physical references at the same TRL position.
                root.GatherUsedFiles(cancellation, files);
                if (root.TrLogFileId != 0) files.Add(root.TrLogFileId);
            }

            if (needsKeyIndexReferences && _replicationKeyIndexReferences != null)
                files.UnionWith(_replicationKeyIndexReferences);
            else
                _replicationKeyIndexReferences = null;
        }
        finally
        {
            foreach (var root in roots) DereferenceRoot(root);
        }
    }

    internal ulong DistanceFromLastKeyIndex(IRootNode root)
    {
        if (IsReplication)
        {
            if (!_hasReplicationKeyIndex || root.TrLogFileId != _replicationKeyIndexTrlId) return ulong.MaxValue;
            return root.TrLogOffset >= _replicationKeyIndexTrlOffset
                ? root.TrLogOffset - _replicationKeyIndexTrlOffset : 0;
        }
        var keyIndex = FileCollection.FileInfos.Where(p => p.Value.FileType == KVFileType.KeyIndex)
            .Select(p => (IKeyIndex)p.Value).FirstOrDefault();
        if (keyIndex == null)
        {
            if (FileCollection.FileInfos.Count(p => p.Value.SubDBId == 0) > 1) return ulong.MaxValue;
            return root.TrLogOffset;
        }

        if (root.TrLogFileId != keyIndex.TrLogFileId) return ulong.MaxValue;
        return root.TrLogOffset - keyIndex.TrLogOffset;
    }

    public T? GetSubDB<T>(long id) where T : class
    {
        if (IsReplication) throw new NotSupportedException("Sub-databases are not supported in replication mode.");
        if (_subDBs.TryGetValue(id, out var subDB))
        {
            if (!(subDB is T db)) throw new ArgumentException($"SubDB of id {id} is not type {typeof(T).FullName}");
            return db;
        }

        if (typeof(T) == typeof(IChunkStorage))
        {
            subDB = new ChunkStorageInKV(id, _fileCollection, _fileSplitSize);
        }

        _subDBs.Add(id, subDB);
        return (T)subDB;
    }

    public void DereferenceRoot(IRootNode currentRoot)
    {
        if (currentRoot.Dereference())
        {
            TryFreeWaitingToDispose();
        }
    }

    public void DereferenceRootNodeInternal(IRootNodeInternal root)
    {
        DereferenceRoot((IRootNode)root);
    }

    public bool IsCorruptedValue(ReadOnlySpan<byte> trueValue)
    {
        var valueFileId = MemoryMarshal.Read<uint>(trueValue);
        if (valueFileId == 0)
        {
            var len = trueValue[4];
            return len > 7;
        }

        var valueSize = MemoryMarshal.Read<int>(trueValue.Slice(8));
        if (valueSize == 0) return false;
        var valueOfs = MemoryMarshal.Read<uint>(trueValue.Slice(4));

        if (valueSize < 0)
        {
            valueSize = -valueSize;
        }

        var file = FileCollection.GetFile(valueFileId);
        if (file == null)
            return true;
        if (valueOfs + (ulong)valueSize <= file.GetSize()) return false;
        // Value written by current writing transaction could be still only in transaction log writer buffer
        return valueFileId != _fileIdWithTransactionLog || _writerWithTransactionLog.Controller == null ||
               valueOfs + (ulong)valueSize > (ulong)_writerWithTransactionLog.GetCurrentPosition();
    }

    public ReadOnlyMemory<byte> ReadValueMemory(ReadOnlySpan<byte> trueValue, ref Memory<byte> buffer, bool copy)
    {
        var valueFileId = MemoryMarshal.Read<uint>(trueValue);
        if (valueFileId == 0)
        {
            var len = trueValue[4];
            var res = trueValue.Slice(5, len);
            if (copy)
            {
                if (buffer.Length < len)
                {
                    buffer = GC.AllocateUninitializedArray<byte>(len);
                }

                res.CopyTo(buffer.Span);
                return buffer[..len];
            }

            return new UnmanagedMemoryManager<byte>(res).Memory;
        }

        var valueSize = MemoryMarshal.Read<int>(trueValue[8..]);
        if (valueSize == 0)
        {
            return default;
        }

        var valueOfs = MemoryMarshal.Read<uint>(trueValue[4..]);

        var compressed = false;
        if (valueSize < 0)
        {
            compressed = true;
            valueSize = -valueSize;
        }

        if (buffer.Length < valueSize)
        {
            buffer = GC.AllocateUninitializedArray<byte>(valueSize);
        }

        var file = FileCollection.GetFile(valueFileId);
        if (file == null)
            throw new BTDBException(
                $"ReadValue({valueFileId},{valueOfs},{valueSize}) compressed: {compressed} file does not exist in {CalcStats()}");
        file.RandomRead(buffer.Span[..valueSize], valueOfs, false);
        if (compressed)
        {
            return _compression.DecompressValue(buffer.Span[..valueSize]);
        }

        return buffer[..valueSize];
    }

    public ReadOnlySpan<byte> ReadValueSpan(ReadOnlySpan<byte> trueValue, scoped ref Span<byte> buffer, bool copy)
    {
        var valueFileId = MemoryMarshal.Read<uint>(trueValue);
        if (valueFileId == 0)
        {
            var len = trueValue[4];
            var res = trueValue.Slice(5, len);
            if (copy)
            {
                if (buffer.Length < len)
                {
                    buffer = GC.AllocateUninitializedArray<byte>(len);
                }

                res.CopyTo(buffer);
                return buffer[..len];
            }

            return res;
        }

        var valueSize = MemoryMarshal.Read<int>(trueValue[8..]);
        if (valueSize == 0)
        {
            return default;
        }

        var valueOfs = MemoryMarshal.Read<uint>(trueValue[4..]);

        var compressed = false;
        if (valueSize < 0)
        {
            compressed = true;
            valueSize = -valueSize;
        }

        if (buffer.Length < valueSize)
        {
            buffer = GC.AllocateUninitializedArray<byte>(valueSize);
        }

        var file = FileCollection.GetFile(valueFileId);
        if (file == null)
            throw new BTDBException(
                $"ReadValue({valueFileId},{valueOfs},{valueSize}) compressed: {compressed} file does not exist in {CalcStats()}");
        file.RandomRead(buffer[..valueSize], valueOfs, false);
        if (compressed)
        {
            return _compression.DecompressValue(buffer[..valueSize]);
        }

        return buffer[..valueSize];
    }

    public void TransactionDisposed(IKeyValueDBTransaction transaction)
    {
        if (_transactions.TryGetValue(transaction, out var disposedValue))
        {
            disposedValue!.Disposed = true;
        }
    }
}
