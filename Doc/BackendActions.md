# Backend actions

`BTDB.BackendActions` runs long, resource-limited background work for applications built on
[`BTDB.Replication.EventSourcing`](ReplicationEventSourcing.md). Application events enqueue and cancel actions in
their own transactions. The replication leader schedules them, any node executes them, and an ordered event hands
each outcome back to the application on every replica. Recipes for timeouts, interruptions, cancellation, partial
results, retries and more are in [the examples](BackendActionsExamples.md). The design, its trade-offs and the
remaining milestones are in [the implementation plan](BackendActionsPlan.md).

The package depends only on `BTDB.Replication.EventSourcing`. It is not production-qualified: failover is tested in
process and in separate node processes over Azurite
([process qualification](../BTDB.BackendActions.Process.Test/README.md)), not yet on live Azure.

## Define an action

```csharp
using BTDB;
using BTDB.BackendActions;

[BackendAction(Cpu = 100, MaxConcurrent = 4, ConcurrencyGroup = "reports", SingleRunningPerTenant = true)]
public class GenerateReport : ActionInput<ReportResult>
{
    public ulong ReportId { get; set; }
}

public class ReportResult
{
    public string BlobName { get; set; } = "";
}

public class GenerateReportHandler : IActionHandler<GenerateReport, ReportResult>
{
    public async Task<ActionResult<ReportResult>> ExecuteAsync(GenerateReport input, IActionContext context)
    {
        // ExecuteAsync runs inside an ambient query scope that already contains the event that started this attempt.
        // Call Ambient.TemporaryCloseTransaction() before a long wait or to observe newer commits in a loop.
        var report = Ambient.Relation<IReports>().FindByIdOrDefault(input.ReportId);
        if (context.Cancellation.IsCancellationRequested) // or let an awaited call throw OperationCanceledException
            return context.CancellationReason == ActionCancellationReason.Interrupted
                ? ActionResult.Interrupted : ActionResult.Cancelled;
        await Task.Delay(100, context.Cancellation);
        return new ReportResult { BlobName = "report-" + input.ReportId }; // converts to ActionResult<ReportResult>
    }

    public void OnFinished(GenerateReport input, ActionOutcome<ReportResult> outcome)
    {
        // Inside the consume of the finishing event, on every replica, once per outcome. Deterministic, like any
        // consume. outcome.Kind is Completed, Failed, Cancelled or Interrupted, or the non-final Progress.
    }
}
```

* Inputs and results are copied, so use plain collections (`List<T>`, `Dictionary<TKey, TValue>`, `HashSet<T>`). An
  input property typed `IDictionary`, `IOrderedDictionary` or `IOrderedSet` is stored as a lazy database collection,
  which the handler cannot read after the worker's query ends.
* `ActionInput<TResult>` carries `TenantId` (0 means none; it scopes fairness, `SingleRunningPerTenant` and the
  per-tenant queries) and `ActionId`, assigned on enqueue. Input classes and their `TResult` types are discovered by
  `BTDB.SourceGenerator` automatically. For actions that return no data, derive from `ActionInput` (whose result is
  `EmptyActionResult`) and implement `IActionHandler<TInput>` (where `ExecuteAsync` returns `Task`, completing on normal
  return and acknowledging cancellation via `OperationCanceledException`) or `IActionHandler<TInput, EmptyActionResult>`
  (returning `ActionResult.Completed` / `Cancelled` / `Interrupted`); `OnFinished` has a default empty implementation
  when no consume-side follow-up is needed.
* Consume-only actions: for delayed or scheduled database work with no off-transaction worker work, derive the input
  from `ActionInput` and implement `IConsumeActionHandler<TInput>` with `void Consume(TInput input)`. The handler runs
  directly inside the consume when due (`DelayedActionsDue`, `ScheduledActionStarted`) or enqueued immediately, on
  every replica, without queueing for a worker or round-tripping through `ActionsStarted` / `ActionFinished`. Non-fatal
  exceptions are isolated via `OnFinishedFailed`.
* `[BackendAction]`: `Cpu` (100 is one core, at least 10 is accounted), `MaxConcurrent` across the cluster (0 is
  unlimited) for the type or its `ConcurrencyGroup`, `SingleRunningPerTenant`, `Priority`, the default of an enqueue or
  scheduled start that names none (`Normal` unless set), and `Name`, by default the input type's full name. Rows store the name, so set it before renaming an input type. After a leader change, attempts that may
  still run count toward both limits until their worker reports them, a worker of their node reports without them,
  or their lease passes.
* `IActionInputUnificator.GetUniqueKey()` returns a `byte[]?` key; null means the input never merges, and an empty
  key merges with other empty keys. An input with the key of a queued action that has not started merges into it.
  Compose a key of several values by writing them into one array, for example with `BinaryPrimitives`. `IActionInputAggregator.TryAggregate(other)` merges the new input's
  content; when it returns false, the queued action stops aggregating and the new input starts another action. Once
  an action starts, a new input with its key creates a new action, so a request never receives a result computed
  before it was made.
* `IActionWithBeforeStart<TInput>.OnBeforeStart(input)` runs in the consume that records a start. An exception
  finishes the attempt as `Failed` with code `BeforeStartFailed`; writes made before it stay, so validate first.
* Failures: throw `BackendActionException(code, message, details)`; any other exception finishes the attempt as
  `Failed` with code `Unexpected`. An outcome larger than `EventPublisherOptions.MaximumEventSize` finishes it as
  `Failed` with code `OutcomeTooLarge`, without its result.
* An exception from `OnFinished` does not undo the outcome: the action still finishes, the handler's writes before it
  stay, and `BackendActions.OnFinishedFailed(id, kind, exception)`, when set, reports it inside the consume. The
  finishing action's unification key is already free there, so an input `OnFinished` enqueues starts a new action.
* Application code that the library's own events run is isolated, so one bug cannot block other actions or stop the
  coordinator. A delayed input whose `GetUniqueKey` or `TryAggregate` throws when it becomes due finishes as `Failed`
  with code `QueueFailed` (attempt 0, or its imported run attempts) without changing the action it would merge into;
  the other due actions queue.
  A scheduled start whose input constructor, `GetUniqueKey` or `TryAggregate` throws skips that occurrence and is
  reported by `BackendActions.OnScheduledStartFailed(name, exception)`. An action keeps the unification key it was
  queued with, so its index entry is removed without calling `GetUniqueKey` again, also after aggregation changed
  the input. When a coordinator's event still fails its consume, for example because a hook such as
  `OnFinishedFailed` throws, the coordinator goes on with the same session: it publishes a rejected batch of due
  actions again one by one, and tries a rejected schedule or due action at its next interval. Such rejections are
  counted by `btdb.backend_actions.coordinator.rejected_events`. An exception from `Enqueue` in an application's own
  consume fails that consume, as before.

## Register and host

Every node registers every action type, because outcomes are handled on every replica. `BTDB.SourceGenerator`
registers each concrete public or internal class implementing `IActionHandler<TInput, TResult>` or
`IConsumeActionHandler<TInput>` with its input's `[BackendAction]` and schedule values and an AOT-safe
`IServiceProvider` factory, without reflection; `RegisterGenerated` adds them all. Handlers come from the given
factory, for example a DI container's resolve, or from their parameterless constructor. Two handlers of one input are
an error. `Register(handler)` registers one handler by hand; it uses the generated values when they exist and reads the
attributes otherwise.

The package works under NativeAOT; `AotActionsSmoke/` publishes and runs a NativeAOT app with actions, and CI runs it.

```csharp
var actions = new BackendActions().RegisterGenerated(type => container.Resolve(type));
actions.RegisterTypes(objectDb);                     // input types for polymorphic storage
await objectDb.InitializeRelations([.. applicationRelations, .. BackendActions.RelationTypes]);
actions.RegisterEvents(dispatcher);                  // before the EventPublisher is constructed
// ... construct the publisher and await publisher.StartAsync(stopping) ...
var host = new BackendActionsHost(actions, publisher,
    app.Services.GetRequiredService<ReplicationLeadership>(),
    app.Services.GetRequiredService<ReplicationLeaderChannel>(),
    new BackendActionsOptions());
var running = host.RunAsync(stopping);               // join it before disposing the publisher
```

`ReplicationLeadership` and `ReplicationLeaderChannel` come from `AddBTDBReplication`; see
[requests to the leader](ReplicationHosting.md#requests-to-the-leader). The host takes the node's identity from the
replication node, so it cannot drift: `NodeId` from the publisher's `EventPublisherOptions.Cluster` (its
[`EventCluster`](ReplicationEventSourcing.md), whose node ID is the replication node's), and `ApplicationGeneration`
from `ReplicationLeadership`, which holds the node's `ReplicationNodeOptions.ApplicationGeneration` once the node
started. Set them in `BackendActionsOptions` only without an `EventCluster` or outside replication; a value set there
must equal the replication node's, or the constructor throws. `NodeId` must be stable across restarts. Other options:
`WorkerCpu` (the node's capacity, by default 100 per processor), `RunWorker`, `Planner` (lease, worker timeout,
attempt limit, capacity shares, CPU overrides, reservations), the poll, plan, delayed and schedule intervals, and
`TimeProvider`, which should be the publisher's.

## Enqueue and cancel

```csharp
// Inside any event handler's Consume: in its transaction, with a deterministic ID and no extra event.
var id = actions.Enqueue(new GenerateReport { ReportId = 7 }, ActionPriority.Low, startAt: ev.When.AddHours(1));
actions.Cancel(id);

// Elsewhere, for example in an API endpoint: inside a query scope, publishes an event with the scope's publisher
// and waits for it to be applied; later reads of the scope see it.
using (publisher.StartQuery())
{
    var other = await actions.EnqueueAsync(new GenerateReport { ReportId = 8 });
    var found = await actions.CancelAsync(other);
}
```

The async methods (`EnqueueAsync`, `CancelAsync`, `SuspendAsync`, `SuspendTenantsAsync`, `ImportAsync`) take no
publisher: inside a query scope they publish with the scope's publisher, inside a consume they apply in its
transaction like their synchronous counterparts, and with no ambient scope they throw.

`QualifiedActionId(TenantId, ActionId)` identifies an action. An input that merges returns the ID of the action it
merged into and allocates no ID of its own. `Enqueue` and `EnqueueAsync` take two optional parameters: `priority`
(`RealTime`, `Normal`, `Low` or `Idle`; without it the type's `[BackendAction(Priority)]`) and `startAt`, where a time
later than the enqueuing event's keeps the action delayed. `EnqueueAsync` resolves the default priority when it
publishes, so the event carries it. A merged input changes neither of the queued action's. Cancelling removes a delayed action without an outcome, finishes a queued one as
`Cancelled` at once, and marks a started one; its worker or the coordinator then finishes it as `Cancelled`.

## Execution

The coordinator runs on the replication leader. It starts actions by priority, then enqueue order within a tenant,
serving tenants with the least recent CPU use first. A worker takes an action when its cost fits the priority's share
of the worker's capacity (`RealTime` 100 %, `Normal` 80 %, `Low` and `Idle` 60 %); an idle worker takes any single
action. A worker of an older `ApplicationGeneration` than the coordinator gets no new actions.

A node of an older build may consume an action whose input, result or progress is of a type it cannot load. It treats
that event as unreadable, as it does an event of an unknown type: with `EventPublisherOptions.Detachment` it stops
consuming gracefully, otherwise its publisher stops (see
[ReplicationEventSourcing](ReplicationEventSourcing.md#detached-nodes-of-an-older-build)). It never calls `OnFinished`
with a stand-in for the result. An event of an action whose type the build does not register is unreadable as well: an
enqueue, a scheduled start, and every later event which reads the action's input. Only when the application registers the
input class with the database by itself does a later event apply, without calling a handler. So keep the handler of a
type you remove until none of its actions remain; see
[ReplicationNode](ReplicationNode.md#changes-that-need-a-new-generation). Once a node stopped consuming, its worker
gets no new actions while the running ones go on, and if it leads, it coordinates no more until another node leads.

A large action could starve while smaller ones keep taking every room a worker frees. When actions of the same or a
less urgent priority start in place of one that fits no worker, it is bypassed; after `Planner.ReserveAfter` (30 s)
of that, it reserves the least used eligible worker. A reserved worker starts nothing else until the action fits it,
at the latest once it is idle; its running attempts go on. A more urgent action taking room a less urgent one needs
does not count, since that is what the capacity shares are for. The reservation ends when the action starts, leaves,
or can no longer start (suspended, or its concurrency limit is full). `TimeSpan.MaxValue` turns reservations off.

Execution is at least once: `ExecuteAsync` can run again after a lost worker, an expired lease (2 min without a
report) or a leader change, so external effects need idempotency. `OnFinished` runs exactly once per outcome: results
of a superseded attempt are ignored. A worker that cannot publish an attempt's outcome reports the attempt as lost
and never runs it again, so the coordinator records a new attempt at once. After `MaxAttempts` (5) lost attempts the
coordinator finishes the action as `Interrupted` with code `AttemptsExhausted`. A stopping worker interrupts its
running attempts and publishes the results and failures of those that still end with one. For the others it publishes
`ActionInterrupted`, which queues the action again at once; an interruption is not the action's fault, so it does not
count toward `MaxAttempts` (`QueuedAction.InterruptedAttempts` counts them). A crash, a lost worker or an expired lease
still counts.

`IActionContext` offers:

* `Cancellation` and `CancellationReason`: `Cancelled`, `Timeout` (after `CancelAfter(delay)`) or `Interrupted`
  (superseded or the worker stops). `ExecuteAsync` returns an `ActionResult<TResult>`: a result, which converts
  implicitly, `ActionResult.Cancelled` or `ActionResult.Interrupted`. The handler acknowledges a cancellation by
  returning one of the latter, without an exception, or by throwing `OperationCanceledException`. The attempt then
  finishes as `Cancelled`, with code `Timeout` for a timeout, or, when interrupted, publishes nothing and runs again
  without using an attempt. A handler may also return `Cancelled` on its own, which finishes the attempt as
  `Cancelled`, or `Interrupted`, which runs it again as a lost attempt that counts toward `MaxAttempts`. A result
  completes the attempt whatever the reason, and so does a failure: any exception other than
  `OperationCanceledException` finishes it as `Failed`, also while interrupted, so an action runs again only when the
  handler acknowledges the interruption. A synchronous handler returns `Task.FromResult<ActionResult<TResult>>(result)`.
* `ActionResult.InterruptedWith(progress)`: an interruption that also commits progress, a `TResult`, in the same
  `ActionInterrupted` event. `OnFinished` receives it as a non-final `Progress` outcome in that event's transaction,
  only while the attempt is current, so the application stores it, the next attempt resumes from it instead of
  running the work again, and progress of a superseded attempt never applies. The action then runs again; a final
  outcome follows later.
* `SubmitPartialAsync(ev)`: publishes an event of the application and returns after this node consumed it, so parts
  keep their order and a slow consumer slows the action down. It does nothing else: the application's own event
  handler consumes the part. It is often used to commit partial progress: each consumed part is durable on every
  replica, so a long action can record the work it has done, and a later attempt can resume from the last committed
  part instead of starting over. It also returns results larger than one event
  (`EventPublisherOptions.MaximumEventSize`, 50 MiB by default): publish the data in parts and return a small final
  result. Put `context.Id` and `context.Attempt` in the event; a new attempt starts from its first part unless it
  resumes from the committed progress, and a superseded attempt's parts can still arrive, so the consume can skip a
  part unless `FindAction(id)` is `Started` with `RunAttempts` equal to its attempt.
* `AdjustResources(cpuDelta)`: changes the CPU the coordinator accounts to this attempt, never below 10.
* Ambient query scope: `ExecuteAsync` already runs inside an ambient query scope on the worker's database (causally
  after the event that started the attempt), so `Ambient.Relation<T>()`, `Ambient.PublishEventAsync`,
  `Ambient.PublishAndWaitEventAsync`, `Ambient.TemporaryCloseTransaction()` and `actions.EnqueueAsync(...)` work
  directly. Call `Ambient.TemporaryCloseTransaction()` before a long wait or external I/O, or to observe newer commits
  in a polling loop.

[The examples](BackendActionsExamples.md#how-an-attempt-ends) tabulate how each way of ending `ExecuteAsync` finishes
the attempt for every cancellation reason, with recipes for timeouts, checkpoints and partial results.

## Schedules

`[RepeatedlyScheduled(minutes)]`, `[DailyScheduled(minuteOfDay)]` and `[MonthlyScheduled(day, minuteOfDay)]` on an
input class with a parameterless constructor start the type once per passed occurrence, in UTC. The first check after
a type appears only records its latest occurrence, and missed occurrences are not caught up. A handler implementing
`IScheduledActionGate.CanStartScheduled(now)` can skip an occurrence. To start a scheduled type by hand, enqueue it.

## Monitoring

In any query or consume scope, on any node:

```csharp
using (publisher.StartQuery())
{
    var all = actions.ListActions();              // delayed, queued and started actions
    var tenant = actions.ListActions(tenantId);
    var one = actions.FindAction(id);
    var busy = actions.HasStartedActions(tenantId);
    var merged = actions.FindByUniqueKey(tenantId, name, key);
    var suspended = actions.SuspendedActions;
    var paused = actions.IsTenantSuspended(tenantId); // or actions.SuspendedTenants
}
var overview = await host.GetOverviewAsync(stopping); // from the leader: workers and their reservations,
                                                      // waiting and running per priority
using (publisher.StartQuery())
{
    await actions.SuspendAsync([name]);            // start no new attempts of these types
    await actions.SuspendTenantsAsync([tenantId]); // nor of these tenants' actions
}
```

Suspension stops new attempts only: running attempts go on, and inputs keep queueing, merging and becoming due.
Resume with `suspended: false`. Inside a consume, for example of an application event that deactivates a tenant,
`actions.SuspendTenants([tenantId])` or `actions.Suspend([name])` suspends in that event's transaction. Tenant 0 holds the actions without a
tenant, scheduled ones included. Suspended tenants are few by design: they are stored in one row.

Meter `BTDB.BackendActions` (`BackendActionsHost.MeterName`, tagged with `btdb.node.instance` and `btdb.node.id`)
counts each worker's started and finished attempts (`btdb.backend_actions.attempts.*`, finished by `kind`), records the
start delay and attempt duration in seconds, and counts failed exchanges. The node whose coordinator runs also counts
its events whose consume failed (`btdb.backend_actions.coordinator.rejected_events`) and reports the gauges
`btdb.backend_actions.waiting`, `running` and `workers`.

## Migrating from another action system

Import the old system's actions once, at the same quiesced barrier as the application's event-store cutover, before
any new coordinator starts:

1. In the old system, stop starting actions, let running ones drain for a bounded time, then stop the old workers.
   Actions still running are left without a result and run again after the import, as after a crash.
2. Quiesce the publishers and read the old action tables from a snapshot at the barrier.
3. Import, in one of two ways:
   * The old tables are in the application's ObjectDB: publish one application event whose consume reads them and
     calls `actions.Import(rows)`, `actions.ImportScheduledRuns(lastRuns)` and, for suspended tenants,
     `actions.SuspendTenants(ids)`. Every replica imports the same rows.
   * The old tables are elsewhere: an export tool calls `actions.ImportAsync(rows, lastRuns, suspended,
     suspendedTenants)` in a query scope, in batches below the publisher's `MaximumEventSize`, in ascending old
     order.
4. Verify queued and delayed counts per action name and tenant and the scheduled last runs (`ListActions`), then start
   the cluster, so the coordinator loads the imported rows. Keep the old tables until the validation window ends.

An `ImportedAction` keeps its `TenantId` and `ActionId` and carries the input (a registered type), priority, old
order, queue time, run attempts, `StartAt` for a delayed action, `IsCancelled` and `IsAggregable`. The import queues
the actions in their old relative order after any already queued, keeps delayed ones delayed, finishes cancelled ones
at once as `Cancelled` through their handler, points each unification key at its latest aggregable action, and raises
the ID allocator above every imported ID. An ID that already exists fails the whole event. An imported action's next
attempt is its run attempts plus one, including after a delayed action becomes due; its original queue time is kept.
`DelayedAction.RunAttempts` stores that history (zero for rows written before this field existed). Upgrade every
replica before resuming delayed actions after cutover, so their due events preserve the same history and queue time.

## Testing handlers

`BTDB.BackendActions.Testing.TestActionContext` runs `ExecuteAsync` without a cluster. It records the events submitted
as partial results, resource adjustments and the requested timeout, and `Cancel(reason)` cancels it. When the handler
under test reads through `Ambient`, wrap `ExecuteAsync` in `using (publisher.StartQuery())`. Test `OnFinished` through
an `EventPublisher`, like any other consume.
