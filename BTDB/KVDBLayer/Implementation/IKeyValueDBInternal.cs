using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using BTDB.Collections;
using BTDB.StreamLayer;

namespace BTDB.KVDBLayer;

public delegate void ValuesIterateAction(uint valueFileId, uint valueOfs, int valueSize);

interface IKeyValueDBInternal : IKeyValueDB
{
    // Local file sizing for compaction, independent of a per-TRL strategy.
    long FileSplitSize { get; }

    Func<CancellationToken, ValueTask>? CompactorStartAction { get; }

    ValueTask FlushTransactionLog();

    long GetGeneration(uint fileId);

    // Compactor sets it when it marks TRL from which the newest KVI can still start, creation of a newer KVI clears it.
    // Unknown files must not be deleted meanwhile, even by next compaction when the one which marked them did not finish.
    bool TransactionLogsWaitForKeyIndex { get; set; }

    // Returns true if any marked file was TRL
    bool MarkAsUnknown(IEnumerable<uint> fileIds);
    IFileCollectionWithFileInfos FileCollection { get; }
    bool ContainsValuesAndDoesNotTouchGeneration(uint fileKey, long dontTouchGeneration);

    bool AreAllTransactionsBeforeFinished(long transactionId);

    // This will reference that root, after use you need to call DereferenceRootNodeInternal
    IRootNodeInternal ReferenceAndGetOldestRoot();

    // References the last published root without publishing a pending batch.
    // After use you need to call DereferenceRootNodeInternal.
    IRootNodeInternal ReferenceAndGetLastCommitted();
    void DereferenceRootNodeInternal(IRootNodeInternal root);

    ValueTask<long> ReplaceBTreeValues(CancellationToken cancellation, RefDictionary<ulong, uint> newPositionMap,
        uint targetFileId);

    ValueTask<long[]> CreateIndexFile(CancellationToken cancellation, long preserveKeyIndexGeneration);
    MemWriter StartPureValuesFile(out uint fileId);
    bool LoadUsedFilesFromKeyIndex(uint fileId, IKeyIndex info);
    long CalculatePreserveKeyIndexGeneration(uint preserveKeyIndexKey);
    ulong DistanceFromLastKeyIndex(IRootNodeInternal root);
    Span<KeyIndexInfo> BuildKeyIndexInfos();
    uint CalculatePreserveKeyIndexKeyFromKeyIndexInfos(ReadOnlySpan<KeyIndexInfo> keyIndexes);
    uint GetTrLogFileId(IRootNodeInternal root);
    void IterateRoot(IRootNodeInternal root, ValuesIterateAction visit);
    void GatherUsedFiles(CancellationToken cancellation, IRootNodeInternal root, ISet<uint> usedFileIds);
}
