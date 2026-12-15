using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using BTDB.Replication.EventLog;
using Xunit;
using static BTDB.Replication.Test.EventLog.EventLogTestExtensions;

namespace BTDB.Replication.Test.EventLog;

public class EventLogLateCreateTest
{
    const string Topic = "t";

    /// An owner sealed its split and then took long to create the successor with its batch. Meanwhile another owner
    /// filled that successor and later splits, and merging deleted it, as a short DeletionDelay allows. The late create
    /// then landed on the free name. Before the 2026-10-28 fix the first owner acknowledged its batch, which no reader
    /// sees, as merged objects cover that range; now it is fenced, so the record is published again elsewhere.
    [Fact]
    public async Task LateSuccessorCreateOnADeletedSplitNameIsNotAcknowledged()
    {
        var storage = new FaultyEventLogStorage();
        var options = new EventLogOptions
        {
            SplitCap = 256, SealFreeSpace = 64, MergeFanOut = 2, MergeLevels = 2, DeletionDelay = TimeSpan.Zero
        };
        Task<EventLogOwnerLane> NewLane(string name) => EventLogOwnerLane.CreateCandidateAsync(storage,
            new(storage, Topic), Topic, options, new TestScheduler(), new(name, "http://" + name), default).AsTask();

        var a = await NewLane("a");
        Assert.Equal(0ul, await a.SubmitAsync(1, 1, Bytes(0, 12), 1, false, 0, default));
        var armed = 1;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        string? blockedKey = null;
        storage.BeforeMutation = operation =>
        {
            if (operation.Kind != "create" || Interlocked.CompareExchange(ref armed, 0, 1) != 1) return default;
            blockedKey = operation.Key;
            return new(gate.Task);
        };
        Task<ulong>? late = null;
        var submitted = 1;
        for (var i = 1; i < 100 && late == null; i++, submitted++)
        {
            var submit = a.SubmitAsync(1, (ulong)i + 1, Bytes(i, 12), (ulong)i + 1, false, 0, default).AsTask();
            await Task.WhenAny(submit, Task.Delay(200));
            if (blockedKey != null) late = submit;
            else await submit;
        }

        Assert.NotNull(late);
        var b = await NewLane("b");
        for (var i = 0; i < 60; i++)
            await b.SubmitAsync(2, (ulong)i + 1, Bytes(1000 + i, 12), (ulong)i + 1, true, 0, default);
        for (var pass = 0; pass < 20 && storage.Inner.Keys.Contains(blockedKey); pass++)
            await new EventLogMerger(storage, Topic, options, new TestScheduler()).RunPassAsync(default);
        Assert.DoesNotContain(blockedKey, storage.Inner.Keys);
        gate.SetResult();
        await Assert.ThrowsAsync<EventLogOwnerLostException>(() => late!.WaitAsync(TimeSpan.FromSeconds(10)));
        var records = await new EventLogStorageReader(storage, Topic).ReadAllAsync();
        Assert.Equal(Enumerable.Range(0, submitted - 1).Select(i => Bytes(i, 12))
                .Concat(Enumerable.Range(0, 60).Select(i => Bytes(1000 + i, 12))),
            records.Select(r => r.Payload.ToArray()));
    }

    /// A topic's reader keeps its listing. Long after it last read, with the default fan-out and deletion delay, the
    /// listed split 17 is merged and deleted, and the owner that was replaced after split 16 publishes again: its create
    /// lands on the free name, and the owner is fenced. Before the 2026-12-15 fix the reader took that split for the
    /// listed one and returned its record, which is no part of history.
    [Fact]
    public async Task ReaderWithAnOldListingDoesNotReadALateCreate()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var storage = new FaultyEventLogStorage(time);
        var options = new EventLogOptions { SplitCap = 256, SealFreeSpace = 200, TimeProvider = time }; // one record a split
        Task<EventLogOwnerLane> NewLane(string name) => EventLogOwnerLane.CreateCandidateAsync(storage,
            new(storage, Topic), Topic, options, new TestScheduler(), new(name, "http://" + name), default).AsTask();
        Task Merge() => new EventLogMerger(storage, Topic, options, new TestScheduler()).RunPassAsync(default).AsTask();

        var replaced = await NewLane("a");
        for (var i = 0; i < 16; i++)
            await replaced.SubmitAsync(1, (ulong)i + 1, Bytes(i, 30), (ulong)i + 1, false, 0, default);
        var owner = await NewLane("b"); // creates split 17, still empty when the reader lists it
        await Merge();
        var reader = new EventLogStorageReader(storage, Topic);
        Assert.Equal(16, (await reader.ReadAllAsync()).Count);

        for (var i = 16; i < 33; i++)
            await owner.SubmitAsync(2, (ulong)i - 15, Bytes(i, 30), (ulong)i - 15, false, 16, default);
        await Merge();
        time.Advance(options.DeletionDelay);
        await Merge();
        var reused = EventLogFormat.SplitKey(Topic, 17);
        Assert.DoesNotContain(reused, storage.Inner.Keys);
        await Assert.ThrowsAsync<EventLogOwnerLostException>(() =>
            replaced.SubmitAsync(1, 17, Bytes(1000, 30), 17, false, 16, default).AsTask());
        Assert.Contains(reused, storage.Inner.Keys);

        Assert.Equal(Enumerable.Range(16, 17).Select(i => Bytes(i, 30)),
            (await reader.ReadAllAsync(16)).Select(r => r.Payload.ToArray()));
    }

    /// As above within one read, which a deletion delay shorter than the read allows: the reader has passed split 1 and
    /// is about to read its successor when that is merged and deleted and the late create lands on its name.
    [Fact]
    public async Task ReaderWalkingOnToALateCreateDoesNotReadIt()
    {
        var storage = new FaultyEventLogStorage();
        var options = new EventLogOptions
        {
            SplitCap = 256, SealFreeSpace = 200, MergeFanOut = 2, MergeLevels = 2, DeletionDelay = TimeSpan.Zero
        };
        Task<EventLogOwnerLane> NewLane(string name) => EventLogOwnerLane.CreateCandidateAsync(storage,
            new(storage, Topic), Topic, options, new TestScheduler(), new(name, "http://" + name), default).AsTask();

        var replaced = await NewLane("a");
        await replaced.SubmitAsync(1, 1, Bytes(0, 30), 1, false, 0, default);
        var reused = EventLogFormat.SplitKey(Topic, 2);
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        storage.BeforeRead = key => key == reused && reached.TrySetResult() ? new(gate.Task) : default;
        var read = new EventLogStorageReader(storage, Topic).ReadAllAsync();
        await reached.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var owner = await NewLane("b");
        for (var i = 1; i < 10; i++)
            await owner.SubmitAsync(2, (ulong)i, Bytes(i, 30), (ulong)i, false, 1, default);
        for (var pass = 0; pass < 20 && storage.Inner.Keys.Contains(reused); pass++)
            await new EventLogMerger(storage, Topic, options, new TestScheduler()).RunPassAsync(default);
        Assert.DoesNotContain(reused, storage.Inner.Keys);
        await Assert.ThrowsAsync<EventLogOwnerLostException>(() =>
            replaced.SubmitAsync(1, 2, Bytes(1000, 30), 2, false, 1, default).AsTask());
        Assert.Contains(reused, storage.Inner.Keys);
        gate.SetResult();

        Assert.Equal(Enumerable.Range(0, 10).Select(i => Bytes(i, 30)),
            (await read.WaitAsync(TimeSpan.FromSeconds(10))).Select(r => r.Payload.ToArray()));
    }
}
