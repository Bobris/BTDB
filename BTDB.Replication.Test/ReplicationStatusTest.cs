using System;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace BTDB.Replication.Test;

public class ReplicationStatusTest
{
    static ReplicationNodeStatus Status(ReplicationNodeRole role, bool ready) =>
        new(role, ready, TimeSpan.Zero, Array.Empty<ReplicationDatabaseStatus>());

    [Fact]
    public async Task WaitForReadyReturnsOnceReadyAndFailsOnStop()
    {
        var status = new ReplicationStatus();
        var waiting = status.WaitForReadyAsync();
        Assert.False(waiting.IsCompleted);

        status.Update(Status(ReplicationNodeRole.Activating, false));
        Assert.False(waiting.IsCompleted);

        status.Update(Status(ReplicationNodeRole.Leader, true));
        await waiting.WaitAsync(TimeSpan.FromSeconds(5));
        // Already ready: completes immediately.
        Assert.True(status.WaitForReadyAsync().IsCompletedSuccessfully);

        // Transiently not ready: waits until ready again or stopped.
        status.Update(Status(ReplicationNodeRole.Activating, false));
        var waitingStop = status.WaitForReadyAsync();
        Assert.False(waitingStop.IsCompleted);
        status.Stop();
        await Assert.ThrowsAsync<InvalidOperationException>(() => waitingStop.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task WaitForReadyHonorsCancellationAndRestartRequired()
    {
        var status = new ReplicationStatus();
        using var cts = new CancellationTokenSource();
        var cancelled = status.WaitForReadyAsync(cts.Token);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled.WaitAsync(TimeSpan.FromSeconds(5)));

        var restarting = status.WaitForReadyAsync();
        status.Update(Status(ReplicationNodeRole.RestartRequired, false));
        await Assert.ThrowsAsync<InvalidOperationException>(() => restarting.WaitAsync(TimeSpan.FromSeconds(5)));
    }
}
