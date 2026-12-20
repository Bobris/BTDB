using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using BTDB.KVDBLayer;
using Xunit;

namespace BTDBTest;

/// <summary>Closing a database while others still read it.</summary>
public class CloseWithReadersTest
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    static async Task<BTreeKeyValueDB> OpenAsync(IFileCollection files)
    {
        var db = new BTreeKeyValueDB(files);
        using var tr = await db.StartWritingTransaction();
        using (var cursor = tr.CreateCursor()) cursor.CreateOrUpdateKeyValue([1], [2]);
        tr.Commit();
        return db;
    }

    [Fact]
    public async Task ADatabaseThatCouldNotCloseRefusesReadersAndClosesOnceTheyEnded()
    {
        using var files = new InMemoryFileCollection();
        var db = await OpenAsync(files);
        var reader = db.StartReadOnlyTransaction();
        Assert.Throws<BTDBException>(db.Dispose);
        Assert.Throws<ObjectDisposedException>(() => db.StartReadOnlyTransaction());
        reader.Dispose();
        // Nothing holds the root any more: this looped forever.
        await Assert.ThrowsAsync<ObjectDisposedException>(() => Task.Run(db.StartReadOnlyTransaction).WaitAsync(Limit));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => Task.Run(db.StartTransaction).WaitAsync(Limit));
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await db.StartWritingTransaction());
        db.Dispose();
        using var again = new BTreeKeyValueDB(files);
        using var tr = again.StartReadOnlyTransaction();
        Assert.Equal(1, tr.GetKeyValueCount());
    }

    [Fact]
    public async Task DrainingWaitsForTheReadersThatRun()
    {
        using var files = new InMemoryFileCollection();
        var db = await OpenAsync(files);
        var reader = db.StartReadOnlyTransaction();
        Assert.False(await db.DrainTransactionsAsync(TimeSpan.FromMilliseconds(20)));
        var draining = db.DrainTransactionsAsync(Limit);
        Assert.Throws<ObjectDisposedException>(() => db.StartReadOnlyTransaction());
        Assert.Equal(1, reader.GetKeyValueCount());
        Assert.False(draining.IsCompleted);
        reader.Dispose();
        Assert.True(await draining);
        db.Dispose();
    }

    [Fact]
    public async Task ReadersThatNeverStopDoNotKeepADatabaseOpen()
    {
        for (var round = 0; round < 200; round++)
        {
            using var files = new InMemoryFileCollection();
            var db = await OpenAsync(files);
            var reads = 0;
            var readers = Enumerable.Range(0, 4).Select(_ => Task.Run(() =>
            {
                while (true)
                {
                    using var tr = db.StartReadOnlyTransaction();
                    Assert.Equal(1, tr.GetKeyValueCount());
                    Interlocked.Increment(ref reads);
                }
            })).ToArray();
            SpinWait.SpinUntil(() => Volatile.Read(ref reads) > 20, Limit);
            Assert.True(await db.DrainTransactionsAsync(Limit));
            db.Dispose();
            foreach (var reader in readers)
                await Assert.ThrowsAsync<ObjectDisposedException>(() => reader.WaitAsync(Limit));
        }
    }
}
