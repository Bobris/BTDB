using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using BTDB.KVDBLayer;
using Xunit;

namespace BTDBTest;

/// Compaction can be cancelled or fail at any point and other transactions run between its steps.
public class KeyValueDBInterruptedCompactionTest
{
    sealed class HookingLogger : IKeyValueDBLogger
    {
        public Action? OnCompactionStart;
        public Action? OnPureValueFile;
        public void ReportTransactionLeak(IKeyValueDBTransaction transaction) { }
        public void CompactionStart(ulong totalWaste) => OnCompactionStart?.Invoke();
        public void CompactionCreatedPureValueFile(uint fileId, ulong size, uint itemsInMap, ulong roughMemory) =>
            OnPureValueFile?.Invoke();
        public void KeyValueIndexCreated(uint fileId, long keyValueCount, ulong size, TimeSpan duration, ulong beforeCompressionSize) { }
        public void TransactionLogCreated(uint fileId) { }
        public void FileMarkedForDelete(uint fileId) { }
        public void LogWarning(string message) { }
    }

    static KeyValueDBOptions Options(IFileCollection files, IKeyValueDBLogger logger) => new()
    {
        FileCollection = files, FileSplitSize = 4096, CompactorScheduler = null, Logger = logger,
        Compression = new NoCompressionStrategy()
    };

    static byte[] Key(int i) => [(byte)(i >> 8), (byte)i];

    static async Task Put(BTreeKeyValueDB db, int key, byte[] value)
    {
        using var tr = await db.StartWritingTransaction();
        using var cursor = tr.CreateCursor();
        cursor.CreateOrUpdateKeyValue(Key(key), value);
        tr.Commit();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task DatabaseIsCompleteAfterCancelledCompactionsWhichAlsoLeaveNoFiles(int cancelled)
    {
        using var files = new InMemoryFileCollection();
        var logger = new HookingLogger();
        using (var db = new BTreeKeyValueDB(Options(files, logger)))
        {
            for (var k = 0; k < 5; k++) await Put(db, 100 + k, [1]);
            db.CreateKvi(CancellationToken.None);
            for (var round = 0; round < 40; round++)
                for (var k = 0; k < 3; k++)
                    await Put(db, k, Enumerable.Repeat((byte)round, 300).ToArray());

            var count = files.GetCount();
            for (var i = 0; i < cancelled; i++)
            {
                using var cancellation = new CancellationTokenSource();
                logger.OnCompactionStart = cancellation.Cancel;
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    db.Compact(cancellation.Token).AsTask());
                Assert.Equal(count, files.GetCount());
            }

            logger.OnCompactionStart = null;
        }

        using (var db = new BTreeKeyValueDB(Options(files, logger)))
        {
            using (var tr = db.StartReadOnlyTransaction()) Assert.Equal(8, tr.GetKeyValueCount());
            // Files left by the cancelled ones are deleted by the first compaction which finishes
            var count = files.GetCount();
            await db.Compact(CancellationToken.None);
            Assert.True(files.GetCount() < count);
        }

        using (var db = new BTreeKeyValueDB(Options(files, logger)))
        using (var tr = db.StartReadOnlyTransaction())
            Assert.Equal(8, tr.GetKeyValueCount());
    }

    [Fact]
    public async Task CompactionContinuesWhenEverythingBeforeItsRestartPointWasErased()
    {
        const int count = 2000;
        using var files = new InMemoryFileCollection();
        var logger = new HookingLogger();
        using var db = new BTreeKeyValueDB(Options(files, logger));
        for (var round = 0; round < 2; round++)
        {
            using var tr = await db.StartWritingTransaction();
            using var cursor = tr.CreateCursor();
            for (var i = 0; i < count; i++)
                if (round == 0 || i % 2 == 0)
                    cursor.CreateOrUpdateKeyValue(Key(i), Enumerable.Repeat((byte)round, 50).ToArray());
            tr.Commit();
        }

        // Compaction waits for this transaction longer than one step may take, so it stops right after its first keys
        IKeyValueDBTransaction? blocking = null;
        var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        logger.OnPureValueFile = () =>
        {
            logger.OnPureValueFile = null;
            blocking = db.StartWritingTransaction().AsTask().GetAwaiter().GetResult();
            blocked.SetResult();
        };
        var compaction = Task.Run(() => db.Compact(CancellationToken.None).AsTask());
        await blocked.Task;
        await Task.Delay(100);
        var erasing = db.StartWritingTransaction().AsTask();
        blocking!.Dispose();
        using (var tr = await erasing)
        {
            using var from = tr.CreateCursor();
            using var to = tr.CreateCursor();
            Assert.True(from.FindFirstKey([]));
            Assert.True(to.FindKeyIndex(count - 11));
            Assert.Equal(count - 10, from.EraseUpTo(to));
            tr.Commit();
        }

        Assert.True(await compaction);
        using var reading = db.StartReadOnlyTransaction();
        using var check = reading.CreateCursor();
        for (var i = count - 10; i < count; i++)
        {
            Assert.True(check.FindExactKey(Key(i)));
            Assert.Equal(Enumerable.Repeat((byte)((i + 1) % 2), 50).ToArray(), check.SlowGetValue());
        }
    }
}
