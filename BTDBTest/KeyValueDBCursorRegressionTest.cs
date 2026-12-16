using System;
using BTDB.KVDBLayer;
using Xunit;

namespace BTDBTest;

public class KeyValueDBCursorRegressionTest
{
    public static TheoryData<string> AllKinds => new() { "InMemory", "BTree" };

    static IKeyValueDB Create(string kind) => kind switch
    {
        "InMemory" => new InMemoryKeyValueDB(),
        _ => new BTreeKeyValueDB(new KeyValueDBOptions
        {
            FileCollection = new InMemoryFileCollection(), Compression = new NoCompressionStrategy(),
            CompactorScheduler = null
        })
    };

    static void Fill(IKeyValueDB db, params byte[][] keys)
    {
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        foreach (var key in keys) cursor.CreateOrUpdateKeyValue(key, key);
        tr.Commit();
    }

    [Fact]
    public void UpsertDiscardsTheOldIndexEvenWhenNoOtherCursorNeedsIt()
    {
        using var db = Create("BTree");
        using var tr = db.StartTransaction();
        using var writer = tr.CreateCursor();
        using var unpositioned = tr.CreateCursor();
        for (byte i = 1; i <= 100; i++)
            writer.CreateOrUpdateKeyValue([i], []);

        Assert.Equal(99, writer.GetKeyIndex());
        Assert.True(writer.CreateOrUpdateKeyValue([0], []));
        Assert.Equal(0, writer.GetKeyIndex());
        Assert.False(writer.CreateOrUpdateKeyValue([75], [1]));
        Assert.True(writer.FindPreviousKey([]));
        Assert.Equal(74, writer.GetKeyIndex());
        Assert.False(writer.CreateOrUpdateKeyValue([40], [2]));
        writer.EraseCurrent();
        Assert.True(writer.FindNextKey([]));
        Assert.Equal(new byte[] { 41 }, writer.SlowGetKey());
        Assert.Equal(40, writer.GetKeyIndex());
        Assert.False(unpositioned.IsValid());
    }

    [Fact]
    public void InsertKeepsPositionedAndErasedCursorsInOrder()
    {
        using var db = Create("BTree");
        Fill(db, [10], [30], [50]);
        using var tr = db.StartTransaction();
        using var writer = tr.CreateCursor();
        using var erased = tr.CreateCursor();
        using var last = tr.CreateCursor();
        Assert.False(last.CreateOrUpdateKeyValue([50], [1]));
        Assert.True(erased.FindExactKey([30]));
        erased.EraseCurrent();

        Assert.True(writer.CreateOrUpdateKeyValue([20], []));
        Assert.False(erased.IsValid());
        Assert.Equal(1, erased.GetKeyIndex());
        Assert.True(writer.CreateOrUpdateKeyValue([40], []));
        Assert.False(erased.IsValid());
        Assert.Equal(1, erased.GetKeyIndex());
        Assert.True(writer.CreateOrUpdateKeyValue([30], []));
        Assert.Equal(2, writer.GetKeyIndex());
        Assert.True(erased.IsValid());
        Assert.Equal(new byte[] { 30 }, erased.SlowGetKey());
        Assert.Equal(4, last.GetKeyIndex());
        Assert.Equal(new byte[] { 50 }, last.SlowGetKey());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void ValueWrittenInCurrentTransactionIsNotCorrupted(string kind)
    {
        using var db = Create(kind);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        var value = new byte[100];
        Random.Shared.NextBytes(value);
        cursor.CreateOrUpdateKeyValue([1], value);
        Span<byte> buffer = default;
        Assert.Equal(value, cursor.GetValueSpan(ref buffer).ToArray());
        Assert.False(cursor.IsValueCorrupted());
        tr.Commit();
        using var tr2 = db.StartReadOnlyTransaction();
        using var cursor2 = tr2.CreateCursor();
        Assert.True(cursor2.FindFirstKey([]));
        Assert.False(cursor2.IsValueCorrupted());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FailedFindFirstKeyInvalidatesCursor(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1, 1], [3, 1]);
        using var tr = db.StartReadOnlyTransaction();
        using var cursor = tr.CreateCursor();
        Assert.True(cursor.FindFirstKey([1]));
        Assert.False(cursor.FindFirstKey([2]));
        Assert.False(cursor.IsValid());
        Assert.Equal(-1, cursor.GetKeyIndex());
        Assert.True(cursor.FindFirstKey([3]));
        Assert.False(cursor.FindFirstKey([4]));
        Assert.False(cursor.IsValid());
        Assert.Equal(-1, cursor.GetKeyIndex());
        // Invalid cursor starts from first key
        Assert.True(cursor.FindNextKey([]));
        Assert.Equal([1, 1], cursor.GetKeySpan(new Span<byte>()).ToArray());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FailedFindNextOrPreviousKeyInvalidatesCursor(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1, 1], [1, 2], [3, 1]);
        using var tr = db.StartReadOnlyTransaction();
        using var cursor = tr.CreateCursor();
        Assert.True(cursor.FindLastKey([1]));
        Assert.False(cursor.FindNextKey([1]));
        Assert.False(cursor.IsValid());
        // Stepping again from the invalid cursor starts at the first key with the prefix.
        Assert.True(cursor.FindNextKey([1]));
        Assert.Equal([1, 1], cursor.GetKeySpan(new Span<byte>()).ToArray());
        Assert.False(cursor.FindPreviousKey([1]));
        Assert.False(cursor.IsValid());
        Assert.True(cursor.FindPreviousKey([1]));
        Assert.Equal([1, 2], cursor.GetKeySpan(new Span<byte>()).ToArray());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FailedFindLastKeyInvalidatesCursor(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1, 1], [3, 1]);
        using var tr = db.StartReadOnlyTransaction();
        using var cursor = tr.CreateCursor();
        Assert.True(cursor.FindLastKey([1]));
        Assert.False(cursor.FindLastKey([2]));
        Assert.False(cursor.IsValid());
        Assert.Equal(-1, cursor.GetKeyIndex());
        // Invalid cursor starts from last key
        Assert.True(cursor.FindPreviousKey([]));
        Assert.Equal([3, 1], cursor.GetKeySpan(new Span<byte>()).ToArray());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FindKeyIndexWithPrefixDoesNotLeavePrefix(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1, 1], [1, 2], [2, 1], [2, 2]);
        using var tr = db.StartReadOnlyTransaction();
        using var cursor = tr.CreateCursor();
        Assert.True(cursor.FindKeyIndex([1], 1));
        Assert.Equal([1, 2], cursor.GetKeySpan(new Span<byte>()).ToArray());
        Assert.False(cursor.FindKeyIndex([1], 2));
        Assert.False(cursor.IsValid());
        Assert.True(cursor.FindKeyIndex([2], 0));
        Assert.Equal(2, cursor.GetKeyIndex());
        Assert.False(cursor.FindKeyIndex([2], -1));
        Assert.False(cursor.IsValid());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FindNotFoundInvalidatesCursor(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1, 1], [3, 1]);
        using var tr = db.StartReadOnlyTransaction();
        using var cursor = tr.CreateCursor();
        Assert.Equal(FindResult.Exact, cursor.Find([1, 1], 0));
        Assert.Equal(FindResult.NotFound, cursor.Find([2, 0], 1));
        Assert.False(cursor.IsValid());
        Assert.Equal(-1, cursor.GetKeyIndex());
        Assert.Equal(FindResult.NotFound, cursor.Find([4, 0], 1));
        Assert.False(cursor.IsValid());
        Assert.Equal(FindResult.NotFound, cursor.Find([0, 0], 1));
        Assert.False(cursor.IsValid());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void InvalidCursorFindPreviousAfterOtherCursorWriteStartsFromLastKey(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1], [3]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        using var writer = tr.CreateCursor();
        Assert.False(cursor.IsValid());
        writer.CreateOrUpdateKeyValue([2], [2]);
        Assert.False(cursor.IsValid());
        Assert.True(cursor.FindPreviousKey([]));
        Assert.Equal([3], cursor.GetKeySpan(new Span<byte>()).ToArray());
        cursor.Invalidate();
        writer.CreateOrUpdateKeyValue([4], [4]);
        Assert.True(cursor.FindNextKey([]));
        Assert.Equal([1], cursor.GetKeySpan(new Span<byte>()).ToArray());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FastIterateAfterOtherCursorWriteContinuesFromCurrentKey(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1], [3], [5]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        using var writer = tr.CreateCursor();
        Assert.True(cursor.FindFirstKey([3]));
        writer.CreateOrUpdateKeyValue([2], [2]);
        var seen = new System.Collections.Generic.List<(long, byte)>();
        Span<byte> buffer = default;
        cursor.FastIterate(ref buffer, (index, key) =>
        {
            seen.Add((index, key[0]));
            return false;
        });
        Assert.Equal([(2L, (byte)3), (3L, (byte)5)], seen);
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FastIterateAfterCurrentKeyWasErasedContinuesFromNextKey(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1], [3], [5]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        Assert.True(cursor.FindFirstKey([3]));
        cursor.EraseCurrent();
        var seen = new System.Collections.Generic.List<(long, byte)>();
        Span<byte> buffer = default;
        cursor.FastIterate(ref buffer, (index, key) =>
        {
            seen.Add((index, key[0]));
            return false;
        });
        Assert.Equal([(1L, (byte)5)], seen);
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void SetValueAfterOtherCursorWrite(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1], [3]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        using var writer = tr.CreateCursor();
        Assert.True(cursor.FindFirstKey([3]));
        writer.CreateOrUpdateKeyValue([2], [2]);
        cursor.SetValue([42]);
        Assert.Equal(2, cursor.GetKeyIndex());
        Assert.True(writer.FindFirstKey([3]));
        Span<byte> buffer = default;
        Assert.Equal([42], writer.GetValueSpan(ref buffer).ToArray());
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FastIterateAfterLastKeyWasErasedDoesNothing(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1], [3]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        using var eraser = tr.CreateCursor();
        Assert.True(cursor.FindLastKey([]));
        Assert.True(eraser.FindLastKey([]));
        eraser.EraseCurrent();
        var calls = 0;
        Span<byte> buffer = default;
        cursor.FastIterate(ref buffer, (_, _) =>
        {
            calls++;
            return false;
        });
        Assert.Equal(0, calls);
        eraser.FastIterate(ref buffer, (_, _) =>
        {
            calls++;
            return false;
        });
        Assert.Equal(0, calls);
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FastIterateAfterOtherCursorErasedCurrentKeyContinuesFromNextKey(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1], [3], [5]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        using var eraser = tr.CreateCursor();
        Assert.True(cursor.FindFirstKey([3]));
        Assert.True(eraser.FindFirstKey([3]));
        eraser.EraseCurrent();
        var seen = new System.Collections.Generic.List<(long, byte)>();
        Span<byte> buffer = default;
        cursor.FastIterate(ref buffer, (index, key) =>
        {
            seen.Add((index, key[0]));
            return false;
        });
        Assert.Equal([(1L, (byte)5)], seen);
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FastIterateAfterOnlyLastKeyWasErasedDoesNothing(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1], [3]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        Assert.True(cursor.FindLastKey([]));
        cursor.EraseCurrent();
        var calls = 0;
        Span<byte> buffer = default;
        cursor.FastIterate(ref buffer, (_, _) =>
        {
            calls++;
            return false;
        });
        Assert.Equal(0, calls);
    }

    [Theory]
    [MemberData(nameof(AllKinds))]
    public void KeyHasPrefixAfterOtherCursorWrite(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1, 1], [3, 3]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        using var writer = tr.CreateCursor();
        Assert.True(cursor.FindFirstKey([3]));
        writer.CreateOrUpdateKeyValue([2], [2]);
        Assert.True(cursor.KeyHasPrefix([3]));
        Assert.False(cursor.KeyHasPrefix([2]));
    }

    /// A cursor that set its value after another cursor inserted a key keeps its key when a key before it is erased.
    /// Before the fix the in-memory cursor kept the tree path SetValue had refilled, so after the erase it read the
    /// next key.
    [Theory]
    [MemberData(nameof(AllKinds))]
    public void SetValueAfterInsertKeepsKeyWhenEarlierKeyIsErased(string kind)
    {
        using var db = Create(kind);
        Fill(db, [1], [2], [3]);
        using var tr = db.StartTransaction();
        using var current = tr.CreateCursor();
        using var inserting = tr.CreateCursor();
        using var erasing = tr.CreateCursor();
        Assert.True(current.FindExactKey([2]));
        Assert.True(inserting.CreateOrUpdateKeyValue([4], [4]));
        current.SetValue([9]);
        Assert.True(erasing.FindExactKey([1]));
        erasing.EraseCurrent();
        Assert.Equal(new byte[] { 2 }, current.SlowGetKey());
        Assert.Equal(new byte[] { 9 }, current.SlowGetValue());
        Assert.Equal(0, current.GetKeyIndex());
    }

    /// FastIterate past the last key leaves the cursor on no key, so iterating again starts at the first key. Before
    /// the fix the in-memory cursor kept an index past the end: iterating again visited nothing or threw.
    [Theory]
    [MemberData(nameof(AllKinds))]
    public void FastIteratePastTheEndInvalidatesCursor(string kind)
    {
        using var db = Create(kind);
        Fill(db, [2], [3]);
        using var tr = db.StartTransaction();
        using var cursor = tr.CreateCursor();
        using var other = tr.CreateCursor();
        Span<byte> buffer = default;
        var visited = new System.Collections.Generic.List<long>();
        cursor.FastIterate(ref buffer, (index, _) =>
        {
            visited.Add(index);
            return false;
        });
        Assert.Equal(new long[] { 0, 1 }, visited);
        Assert.False(cursor.IsValid());
        Assert.True(other.CreateOrUpdateKeyValue([1], [1]));
        visited.Clear();
        cursor.FastIterate(ref buffer, (index, _) =>
        {
            visited.Add(index);
            return false;
        });
        Assert.Equal(new long[] { 0, 1, 2 }, visited);
    }
}
