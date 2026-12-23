using System;
using System.Threading.Tasks;

namespace BTDB.Replication;

/// <summary>Node-scoped monotonic scheduling. Callbacks must be serialized by the implementation.</summary>
public interface IReplicationScheduler
{
    TimeSpan Elapsed { get; }

    /// <summary>
    /// Queue a callback, including for zero delay; never invoke it inline.
    /// Disposal prevents a queued callback from starting, but does not undo an external operation it dispatched.
    /// </summary>
    IDisposable Schedule(TimeSpan delay, Action callback, string description);

    /// <summary>
    /// Run long local work which must not delay the callbacks. By default it runs inline, which keeps simulations
    /// deterministic; an implementation running callbacks in real time must run it outside of them.
    /// </summary>
    Task RunInBackground(Func<Task> work) => work();
}
