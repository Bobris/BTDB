using BTDB.BackendActions;
using Microsoft.Extensions.Hosting;

namespace BTDB.Replication.Node;

/// <summary>
/// Backend actions on this node: its worker and, while the node leads, the coordinator. The leader spreads long work over
/// the nodes and starts it again elsewhere when a node goes. Registered after the node, so it stops first: the worker
/// interrupts its attempts while the publisher still runs, and they go on on another node.
/// </summary>
sealed class NodeActionsService(BTDBNode node, BackendActions.BackendActions actions, ReplicationLeadership leadership,
    ReplicationLeaderChannel channel, NodeSettings settings, TimeProvider time) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stopping)
    {
        try
        {
            var publisher = await node.Ready.WaitAsync(stopping);
            var options = new BackendActionsOptions
            {
                WorkerCpu = settings.ActionWorkerCpu ?? Math.Max(Environment.ProcessorCount * 100, 1000),
                // A node that goes takes its running actions with it: another node starts them again after the worker
                // timeout, or after the lease when the leader went too, since a new leader never heard from that worker.
                // Workers report every poll.
                Planner = { WorkerTimeout = TimeSpan.FromSeconds(10), Lease = TimeSpan.FromSeconds(15) },
                PollTimeout = TimeSpan.FromSeconds(3),
                TimeProvider = time // what starts timed and repeated actions; a test moves it
            };
            settings.ConfigureActions?.Invoke(options);
            await new BackendActionsHost(actions, publisher, leadership, channel, options).RunAsync(stopping);
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested) { }
    }
}
