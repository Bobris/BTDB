using System.Diagnostics.CodeAnalysis;
using BTDB.KVDBLayer;
using BTDB.ODBLayer;
using BTDB.Replication.EventSourcing;

namespace BTDB.BackendActions;

/// <summary>A registered action type: its limits and typed handler invokers.</summary>
internal sealed class ActionType
{
    internal required string Name { get; init; }
    internal required Type InputType { get; init; }
    internal required int Cpu { get; init; }
    internal required int MaxConcurrent { get; init; }
    internal required string? ConcurrencyGroup { get; init; }
    /// <summary>What MaxConcurrent and SingleRunningPerTenant count: the concurrency group, or the type alone.</summary>
    internal string Group => ConcurrencyGroup ?? Name;
    internal required bool SingleRunningPerTenant { get; init; }
    /// <summary>The priority of an enqueue that names none.</summary>
    internal required ActionPriority Priority { get; init; }
    internal required Func<IActionInput, IActionContext, Task<(ActionResultKind Kind, object? Result)>> Execute { get; init; }
    internal required Action<IActionInput, ActionOutcomeKind, ulong, object?, ActionError?> Finished { get; init; }
    internal required Action<IActionInput>? BeforeStart { get; init; }
    internal bool ConsumeOnly { get; init; }
    /// <summary>The handler takes no result (<see cref="ActionInput"/>): a result or progress an attempt reports, as an
    /// earlier build of the type may have returned, is dropped unread.</summary>
    internal bool NoResult { get; init; }
    internal ActionScheduleAttribute? Schedule { get; init; }
    /// <summary>A new input for a scheduled start.</summary>
    internal Func<IActionInput>? Create { get; init; }
    internal IScheduledActionGate? Gate { get; init; }
}

/// <summary>
/// Action types of one application and the consume-side operations on their replicated state. Register every type,
/// then <see cref="RegisterEvents"/> on the application's dispatcher before the publisher is constructed, include
/// <see cref="RelationTypes"/> in the database's relation initialization and call <see cref="RegisterTypes"/> on it.
/// </summary>
public sealed partial class BackendActions
{
    /// <summary>Relations to add to the application's <c>InitializeRelations</c> list.</summary>
    public static IReadOnlyList<Type> RelationTypes { get; } =
        [typeof(IQueuedActions), typeof(IDelayedActions), typeof(IActionInputIndexes), typeof(IBackendActionsStates),
            typeof(IScheduledActionRuns)];

    internal readonly ActionChanges Changes = new();
    readonly Dictionary<Type, ActionType> _byInput = new();
    readonly Dictionary<string, ActionType> _byName = new(StringComparer.Ordinal);
    bool _frozen;

    /// <summary>Called inside the consume when a handler's <c>OnFinished</c> throws an exception that is not fatal;
    /// the outcome still counts and the handler's writes before the exception stay. Without it the exception is
    /// ignored, so one failing handler does not stop the action from finishing or block the coordinator. Like any
    /// consume it runs on every replica.</summary>
    public Action<QualifiedActionId, ActionOutcomeKind, Exception>? OnFinishedFailed { get; set; }

    /// <summary>Called inside the consume when a scheduled start cannot queue its input, because the input's
    /// constructor, <c>GetUniqueKey</c> or <c>TryAggregate</c> threw an exception that is not fatal. The occurrence is
    /// skipped and the next one starts as usual. Like any consume it runs on every replica.</summary>
    public Action<string, Exception>? OnScheduledStartFailed { get; set; }

    /// <summary>Fallback publisher used by <see cref="EnqueueAsync"/>, <see cref="CancelAsync"/>,
    /// <see cref="SuspendAsync"/>, <see cref="SuspendTenantsAsync"/> and <see cref="ImportAsync"/> when called outside
    /// an active <see cref="Ambient"/> scope. Inside a query or consume scope, <see cref="Ambient"/> always wins.</summary>
    public IEventPublisher? DefaultPublisher { get; set; }

    /// <summary>Registers an action type and its handler. The type's metadata comes from the source generator when
    /// it generated the handler's input, otherwise from the input's attributes through reflection, which trimming
    /// supports: the annotation keeps the input's parameterless constructor for scheduled starts.</summary>
    public BackendActions Register<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)]
        TInput, TResult>(IActionHandler<TInput, TResult> handler)
        where TInput : ActionInput<TResult> where TResult : class =>
        Register(handler, GeneratedActions.Metadata<TInput>() ?? ActionMetadata.Reflect<TInput>());

    /// <summary>Registers a worker action type that returns no result and its handler.</summary>
    public BackendActions Register<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)]
        TInput>(IActionHandler<TInput> handler)
        where TInput : ActionInput =>
        Register(handler, GeneratedActions.Metadata<TInput>() ?? ActionMetadata.Reflect<TInput>());

    /// <summary>Registers a consume-only action type and its handler; its <see cref="IConsumeActionHandler{TInput}.Consume"/>
    /// runs directly inside the consume when due or enqueued, without a worker round-trip.</summary>
    public BackendActions Register<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)]
        TInput>(IConsumeActionHandler<TInput> handler)
        where TInput : ActionInput =>
        Register(handler, GeneratedActions.Metadata<TInput>() ?? ActionMetadata.Reflect<TInput>());

    /// <summary>Registers every handler the source generator found in the loaded assemblies, or those whose type
    /// <paramref name="include"/> accepts. Handlers come from <paramref name="handlers"/>, for example an IOC container's
    /// resolve; without it each handler needs a parameterless constructor.</summary>
    public BackendActions RegisterGenerated(Func<Type, object>? handlers = null, Func<Type, bool>? include = null)
    {
        var instances = new Dictionary<Type, object>();
        foreach (var action in GeneratedActions.All)
            if (include?.Invoke(action.HandlerType) ?? true) action.RegisterTo(this, handlers, instances);
        return this;
    }

    internal BackendActions Register<TInput>(IConsumeActionHandler<TInput> handler, ActionMetadata metadata)
        where TInput : ActionInput =>
        RegisterCore<TInput>(handler, metadata,
            static (_, _) => Task.FromResult((ActionResultKind.Completed, (object?)null)),
            (input, kind, _, _, _) =>
            {
                if (kind == ActionOutcomeKind.Completed) handler.Consume((TInput)input);
            },
            beforeStart: null, consumeOnly: true, noResult: true);

    internal BackendActions Register<TInput, TResult>(IActionHandler<TInput, TResult> handler, ActionMetadata metadata)
        where TInput : ActionInput<TResult> where TResult : class =>
        RegisterCore<TInput>(handler, metadata,
            async (input, context) =>
            {
                var result = await handler.ExecuteAsync((TInput)input, context).ConfigureAwait(false);
                return (result.Kind, result.Result);
            },
            (input, kind, attempt, result, error) =>
                handler.OnFinished((TInput)input, new(kind, attempt, (TResult?)result, error)),
            handler is IActionWithBeforeStart<TInput> before ? input => before.OnBeforeStart((TInput)input) : null,
            consumeOnly: false, noResult: typeof(TResult) == typeof(EmptyActionResult));

    internal BackendActions Register<TInput>(IActionHandler<TInput> handler, ActionMetadata metadata)
        where TInput : ActionInput =>
        RegisterCore<TInput>(handler, metadata,
            async (input, context) =>
            {
                await handler.ExecuteAsync((TInput)input, context).ConfigureAwait(false);
                return (ActionResultKind.Completed, null);
            },
            (input, kind, attempt, _, error) =>
                handler.OnFinished((TInput)input, new(kind, attempt, null, error)),
            handler is IActionWithBeforeStart<TInput> before ? input => before.OnBeforeStart((TInput)input) : null,
            consumeOnly: false, noResult: true);

    BackendActions RegisterCore<TInput>(object handler, ActionMetadata metadata,
        Func<IActionInput, IActionContext, Task<(ActionResultKind Kind, object? Result)>> execute,
        Action<IActionInput, ActionOutcomeKind, ulong, object?, ActionError?> finished,
        Action<IActionInput>? beforeStart, bool consumeOnly, bool noResult)
        where TInput : IActionInput
    {
        ArgumentNullException.ThrowIfNull(handler);
        if (_frozen) throw new InvalidOperationException("Register action types before registering events.");
        if (metadata.Cpu < 0 || metadata.MaxConcurrent < 0 || !Enum.IsDefined(metadata.Priority))
            throw new ArgumentException($"Invalid limits of action {typeof(TInput).FullName}.");
        if (metadata.Schedule != null && metadata.Create == null)
            throw new ArgumentException($"Scheduled action {typeof(TInput).FullName} needs a parameterless constructor.");
        var type = new ActionType
        {
            Name = metadata.Name ?? typeof(TInput).FullName!,
            InputType = typeof(TInput),
            Cpu = metadata.Cpu,
            MaxConcurrent = metadata.MaxConcurrent,
            ConcurrencyGroup = metadata.ConcurrencyGroup,
            SingleRunningPerTenant = metadata.SingleRunningPerTenant,
            Priority = metadata.Priority,
            Execute = execute,
            Finished = finished,
            BeforeStart = beforeStart,
            ConsumeOnly = consumeOnly,
            NoResult = noResult,
            Schedule = metadata.Schedule,
            Create = metadata.Schedule == null ? null : metadata.Create,
            Gate = handler as IScheduledActionGate
        };
        if (_byName.ContainsKey(type.Name)) throw new ArgumentException($"Action name {type.Name} is already registered.");
        _byInput.Add(typeof(TInput), type);
        _byName.Add(type.Name, type);
        return this;
    }

    /// <summary>Registers the library's events on the application's dispatcher; no action type can be added after.</summary>
    public void RegisterEvents(EventDispatcher dispatcher)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        _frozen = true;
        var handler = new BackendActionsEventHandler(this);
        dispatcher.Register<ActionEnqueued, ActionEnqueuedResult>(handler)
            .Register<ActionCancelRequested, ActionCancelResult>(handler)
            .Register<CoordinatorActivated>(handler)
            .Register<ActionsStarted>(handler)
            .Register<ActionFinished>(handler)
            .Register<ActionInterrupted>(handler)
            .Register<DelayedActionsDue>(handler)
            .Register<ScheduledActionStarted>(handler)
            .Register<ActionsSuspended>(handler)
            .Register<ActionsImported>(handler);
    }

    /// <summary>Registers every input type for polymorphic storage in the database's action rows.</summary>
    public void RegisterTypes(IObjectDB database)
    {
        ArgumentNullException.ThrowIfNull(database);
        foreach (var type in _byInput.Keys) database.RegisterType(type);
    }

    internal IReadOnlyCollection<ActionType> Types => _byName.Values;

    internal ActionType TypeOf(IActionInput input) => _byInput.TryGetValue(input.GetType(), out var type) ? type
        : throw new InvalidOperationException($"Action input {input.GetType().FullName} is not registered.");

    internal ActionType? TypeOf(string name) => _byName.GetValueOrDefault(name);

    // Only a build which registers a type publishes its enqueues and scheduled starts. This one cannot make the same
    // change, and passing the event without it would leave a different history.
    static UnreadableEventDataException NotRegistered(string name) =>
        new($"The action type '{name}' is not registered in this build.");

    internal void EnsureRegistered(IActionInput input)
    {
        if (!_byInput.ContainsKey(input.GetType())) throw NotRegistered(input.GetType().FullName!);
    }

    // The database cannot load an input whose class this build does not register. Inside a consume the event then is
    // unreadable, as one which carries such an input: rejecting it would leave a different history than on the nodes
    // which can apply it. An input that loads without its handler is fine; its action calls nothing.
    static T? FindRow<T>(Func<ulong, ulong, T?> find, ulong tenantId, ulong actionId) where T : class
    {
        try
        {
            return find(tenantId, actionId);
        }
        catch (BTDBException error) when (!Ambient.IsQuery)
        {
            throw new UnreadableEventDataException($"This build cannot load action {tenantId}/{actionId}: {error.Message}");
        }
    }

    static QueuedAction? FindQueued(ulong tenantId, ulong actionId) =>
        FindRow(Ambient.Relation<IQueuedActions>().FindByIdOrDefault, tenantId, actionId);

    static DelayedAction? FindDelayed(ulong tenantId, ulong actionId) =>
        FindRow(Ambient.Relation<IDelayedActions>().FindByIdOrDefault, tenantId, actionId);

    /// <summary>Throws in the publisher's query when this node cannot load the action to cancel, so the request fails
    /// for its caller rather than stopping every node that cannot load it either.</summary>
    internal static void CheckCancel(ActionCancelRequested ev) => FindQueued(ev.TenantId, ev.ActionId);

    /// <summary>Enqueues as <see cref="Enqueue"/> does and returns the action it queued into. Inside a query scope it
    /// publishes <see cref="ActionEnqueued"/> with the scope's publisher and waits for its consume; inside a consume it
    /// queues in the consume's transaction; outside an ambient scope it publishes with <see cref="DefaultPublisher"/>
    /// when configured.</summary>
    public async Task<QualifiedActionId> EnqueueAsync(IActionInput input, ActionPriority? priority = null,
        DateTime? startAt = null, CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        if (Ambient.IsActive && !Ambient.IsQuery) return Enqueue(input, priority, startAt);
        EnsureCanPublishExternal();
        // The event carries the resolved priority, so every replica queues with the same one.
        var result = await PublishAndWaitExternalAsync(new ActionEnqueued
        {
            Input = input, Priority = priority ?? TypeOf(input).Priority, StartAt = startAt
        }, cancellation).ConfigureAwait(false);
        return new(result.TenantId, result.ActionId);
    }

    /// <summary>Cancels as <see cref="Cancel"/> does: inside a query scope by publishing
    /// <see cref="ActionCancelRequested"/> with the scope's publisher, inside a consume in its transaction, or outside
    /// an ambient scope with <see cref="DefaultPublisher"/> when configured. False when no queued or delayed action has
    /// the ID.</summary>
    public async Task<bool> CancelAsync(QualifiedActionId id, CancellationToken cancellation = default)
    {
        if (Ambient.IsActive && !Ambient.IsQuery) return Cancel(id);
        return (await PublishAndWaitExternalAsync(new ActionCancelRequested
        {
            TenantId = id.TenantId, ActionId = id.ActionId
        }, cancellation).ConfigureAwait(false)).Found;
    }

    /// <summary>Queues an action in the current consume, in its transaction, and returns its ID: the ID of the queued
    /// action the input merged into, or a new one allocated deterministically when the input's ActionId is zero.
    /// Without <paramref name="priority"/> it uses the type's <see cref="BackendActionAttribute.Priority"/>; a
    /// <paramref name="startAt"/> after the enqueuing event's time keeps the action delayed until then. A merged input
    /// changes neither of the queued action's.</summary>
    public QualifiedActionId Enqueue(IActionInput input, ActionPriority? priority = null, DateTime? startAt = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        var ev = CurrentConsume();
        var type = TypeOf(input);
        var resolved = priority ?? type.Priority;
        if (startAt > ev.When)
        {
            if (input.ActionId == 0) input.ActionId = Ambient.AllocateId();
            Ambient.Relation<IDelayedActions>().Insert(new()
            {
                TenantId = input.TenantId, ActionId = input.ActionId, StartAt = startAt.Value, Name = type.Name,
                Priority = resolved, Input = input, QueuedAt = ev.When
            });
            return new(input.TenantId, input.ActionId);
        }
        return Queue(type.Name, input.TenantId, input.ActionId, input, resolved, ev);
    }

    /// <summary>Cancels an action in the current consume. A delayed action is removed, and so is a queued one that
    /// has not started, after its handler's <see cref="ActionOutcomeKind.Cancelled"/> outcome. A started action is
    /// marked cancelled and finishes through its worker or the coordinator. False when no such action exists.</summary>
    public bool Cancel(QualifiedActionId id)
    {
        CurrentConsume();
        if (Ambient.Relation<IDelayedActions>().RemoveById(id.TenantId, id.ActionId)) return true;
        var queued = Ambient.Relation<IQueuedActions>();
        if (FindQueued(id.TenantId, id.ActionId) is not { } row) return false;
        if (row.IsStarted)
        {
            if (!row.IsCancelled)
            {
                row.IsCancelled = true;
                queued.Update(row);
                Changed(id);
            }
            return true;
        }
        Complete(row, ActionOutcomeKind.Cancelled, row.RunAttempts, null, null);
        return true;
    }

    /// <summary>Suspends action types as <see cref="Suspend(IEnumerable{string}, bool)"/> does: inside a query scope
    /// by publishing <see cref="ActionsSuspended"/> with the scope's publisher, inside a consume in its
    /// transaction.</summary>
    public Task SuspendAsync(IEnumerable<string> names, bool suspended = true, CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(names);
        return SuspendAsync(names.ToList(), [], suspended, cancellation);
    }

    /// <summary>Suspends tenants as <see cref="SuspendTenants"/> does: inside a query scope by publishing
    /// <see cref="ActionsSuspended"/> with the scope's publisher, inside a consume in its transaction.</summary>
    public Task SuspendTenantsAsync(IEnumerable<ulong> tenantIds, bool suspended = true,
        CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(tenantIds);
        return SuspendAsync([], tenantIds.ToList(), suspended, cancellation);
    }

    async Task SuspendAsync(List<string> names, List<ulong> tenantIds, bool suspended, CancellationToken cancellation)
    {
        if (Ambient.IsActive && !Ambient.IsQuery)
        {
            CurrentConsume();
            Suspend(names, tenantIds, suspended);
            return;
        }
        await PublishExternalAsync(new ActionsSuspended
        {
            Names = names, TenantIds = tenantIds, Suspended = suspended
        }, cancellation).ConfigureAwait(false);
    }

    void EnsureCanPublishExternal()
    {
        if (!Ambient.IsActive && DefaultPublisher is null)
            _ = Ambient.IsQuery; // throw standard "Ambient context is not active."
    }

    ValueTask PublishExternalAsync(PureEvent ev, CancellationToken cancellation)
    {
        if (Ambient.IsActive) return Ambient.PublishEventAsync(ev, cancellation);
        if (DefaultPublisher is { } publisher) return publisher.PublishAsync(ev, cancellation);
        _ = Ambient.IsQuery;
        return ValueTask.CompletedTask;
    }

    Task<TResult> PublishAndWaitExternalAsync<TResult>(EventWithResult<TResult> ev, CancellationToken cancellation)
        where TResult : class
    {
        if (Ambient.IsActive) return Ambient.PublishAndWaitEventAsync(ev, cancellation);
        if (DefaultPublisher is { } publisher) return publisher.PublishAndWaitAsync(ev, cancellation);
        _ = Ambient.IsQuery;
        return null!;
    }

    /// <summary>Suspends or resumes action types in the current consume: suspended types start no new attempts,
    /// running ones go on, and their inputs keep queueing.</summary>
    public void Suspend(IEnumerable<string> names, bool suspended = true)
    {
        ArgumentNullException.ThrowIfNull(names);
        CurrentConsume();
        Suspend(names.ToList(), [], suspended);
    }

    /// <summary>Suspends or resumes tenants in the current consume, for example when an application event deactivates
    /// a tenant: their actions start no new attempts, running ones go on, and their inputs keep queueing. Tenant 0
    /// holds the actions without a tenant, scheduled ones included.</summary>
    public void SuspendTenants(IEnumerable<ulong> tenantIds, bool suspended = true)
    {
        ArgumentNullException.ThrowIfNull(tenantIds);
        CurrentConsume();
        Suspend([], tenantIds.ToList(), suspended);
    }

    /// <summary>The suspended action types, from the ambient query or consume snapshot.</summary>
    public IReadOnlyList<string> SuspendedActions =>
        Ambient.Relation<IBackendActionsStates>().FindByIdOrDefault(0)?.Suspended ?? [];

    /// <summary>The suspended tenants in ascending order, from the ambient query or consume snapshot.</summary>
    public IReadOnlyList<ulong> SuspendedTenants =>
        Ambient.Relation<IBackendActionsStates>().FindByIdOrDefault(0)?.SuspendedTenants ?? [];

    public bool IsTenantSuspended(ulong tenantId) =>
        Ambient.Relation<IBackendActionsStates>().FindByIdOrDefault(0)?.SuspendedTenants.BinarySearch(tenantId) >= 0;

    internal void Suspend(List<string> names, List<ulong> tenantIds, bool suspended)
    {
        if (names.Count == 0 && tenantIds.Count == 0) return;
        var state = State();
        state.Suspended = Toggle(state.Suspended, names, suspended, StringComparer.Ordinal);
        state.SuspendedTenants = Toggle(state.SuspendedTenants, tenantIds, suspended, Comparer<ulong>.Default);
        Ambient.Relation<IBackendActionsStates>().Update(state);
        Changed(ActionChanges.Settings);
    }

    static List<T> Toggle<T>(List<T> current, List<T> changes, bool add, IComparer<T> comparer)
    {
        if (changes.Count == 0) return current;
        var set = new SortedSet<T>(current, comparer);
        foreach (var item in changes)
            if (add) set.Add(item);
            else set.Remove(item);
        return set.ToList();
    }

    internal void ActivateCoordinator(Guid session)
    {
        var state = State();
        state.CoordinatorSession = session;
        Ambient.Relation<IBackendActionsStates>().Update(state);
        Changed(ActionChanges.Settings); // a running coordinator of another session learns it was replaced
    }

    internal void Start(ActionsStarted ev)
    {
        if (ev.Session == Guid.Empty || ev.Session != State().CoordinatorSession) return;
        var queued = Ambient.Relation<IQueuedActions>();
        foreach (var started in ev.Actions)
        {
            // Also a rejected start: the coordinator then releases the attempt's worker.
            Changed(new(started.TenantId, started.ActionId));
            if (FindQueued(started.TenantId, started.ActionId) is not { } row || row.IsCancelled ||
                started.Attempt != row.RunAttempts + 1)
                continue;
            if (!row.IsStarted) RemoveIndex(row);
            row.IsStarted = true;
            row.IsAggregable = false;
            row.RunAttempts = started.Attempt;
            row.WorkerSession = started.WorkerSession;
            row.WorkerNode = started.WorkerNode;
            row.StartEventId = ev.EventId;
            if (TypeOf(row.Name)?.BeforeStart is { } before)
            {
                try
                {
                    before((IActionInput)row.Input!);
                }
                catch (Exception error) when (!EventPublisherOptions.DefaultIsFatalConsumeException(error))
                {
                    Complete(row, ActionOutcomeKind.Failed, row.RunAttempts, null,
                        new() { Code = "BeforeStartFailed", Message = error.Message, Details = error.ToString() });
                    continue;
                }
            }
            queued.Update(row);
        }
    }

    // Rejects an unknown or non-final outcome at publication; the consume checks again for events in the log already.
    internal static void CheckKind(ActionFinished ev)
    {
        if (!Enum.IsDefined(ev.Kind) || ev.Kind == ActionOutcomeKind.Progress)
            throw new ArgumentException("Unknown action outcome.");
    }

    internal void Finish(ActionFinished ev)
    {
        CheckKind(ev);
        if (FindQueued(ev.TenantId, ev.ActionId) is not { IsStarted: true } row || row.RunAttempts != ev.Attempt)
            return; // a superseded attempt or an action that already finished
        Complete(row, ev.Kind, ev.Attempt, Reported(row.Name, ev.Result, "The action result"), ev.Error);
    }

    internal void Interrupt(ActionInterrupted ev)
    {
        var queued = Ambient.Relation<IQueuedActions>();
        if (FindQueued(ev.TenantId, ev.ActionId) is not { IsStarted: true } row || row.RunAttempts != ev.Attempt)
            return; // a superseded attempt, a repeated report or an action that already finished
        if (Reported(row.Name, ev.Progress, "The action progress") is { } progress)
        {
            OnFinished(row, ActionOutcomeKind.Progress, ev.Attempt, progress, null);
            if (queued.FindByIdOrDefault(ev.TenantId, ev.ActionId) is not { IsStarted: true } current ||
                current.RunAttempts != ev.Attempt)
                return; // OnFinished finished the action itself
            row = current;
        }
        if (ev.CountsAsAttempt) return; // the worker reports the attempt lost
        if (row.IsCancelled)
        {
            Complete(row, ActionOutcomeKind.Cancelled, row.RunAttempts, null, null);
            return;
        }
        row.IsStarted = false;
        row.InterruptedAttempts++;
        queued.Update(row);
        Changed(new(row.TenantId, row.ActionId));
    }

    // What an attempt reported, as its type's OnFinished receives it. A type that takes no result drops it unread, even
    // a type this build cannot load: an earlier build of the action may have returned one, and every build must write
    // the same history for the event. Otherwise a stand-in for an unknown type makes the event unreadable, rather than
    // reaching OnFinished; an unregistered type calls nothing, so its value is not read.
    object? Reported(string name, object? value, string field)
    {
        if (TypeOf(name) is not { } type) return value;
        if (type.NoResult) return null;
        UnreadableEventDataException.ThrowIfUnknownType(value, field);
        return value;
    }

    internal void QueueDue(DelayedActionsDue ev)
    {
        var delayed = Ambient.Relation<IDelayedActions>();
        foreach (var key in ev.Actions)
        {
            if (FindDelayed(key.TenantId, key.ActionId) is not { } row || row.StartAt > ev.When) continue;
            delayed.RemoveById(row.TenantId, row.ActionId);
            try
            {
                // By its stored name, so an unregistered type queues like any row and waits for its type.
                Queue(row.Name, row.TenantId, row.ActionId, row.Input, row.Priority, ev, row.RunAttempts, row.QueuedAt);
            }
            catch (Exception error) when (!EventPublisherOptions.DefaultIsFatalConsumeException(error))
            {
                // The input's own GetUniqueKey or TryAggregate threw before Queue wrote anything. Failing the whole
                // event would block every other due action and stop the coordinator that publishes it.
                OnFinished(new(row.TenantId, row.ActionId), row.Name, row.Input, ActionOutcomeKind.Failed,
                    row.RunAttempts, null, QueueFailed(error));
            }
        }
    }

    internal void StartScheduled(ScheduledActionStarted ev)
    {
        var runs = Ambient.Relation<IScheduledActionRuns>();
        var run = runs.FindByIdOrDefault(ev.Name);
        if ((run?.LastRun ?? default) != ev.ExpectedLastRun) return; // another start already moved it
        runs.Upsert(new() { Name = ev.Name, LastRun = ev.NewLastRun });
        if (ev.Start && TypeOf(ev.Name) == null) throw NotRegistered(ev.Name);
        if (ev.Start && TypeOf(ev.Name) is { Create: { } create } type)
        {
            try
            {
                var input = create();
                Queue(type.Name, input.TenantId, input.ActionId, input, type.Priority, ev);
            }
            catch (Exception error) when (!EventPublisherOptions.DefaultIsFatalConsumeException(error))
            {
                // Rethrowing would roll the last run back, and the coordinator would publish the start again forever.
                OnScheduledStartFailed?.Invoke(type.Name, error);
            }
        }
    }

    static ActionError QueueFailed(Exception error) =>
        new() { Code = "QueueFailed", Message = error.Message, Details = error.ToString() };

    /// <summary>Queues an input, or merges it into the queued action with its key. An actionId of zero allocates one
    /// only when a new action is queued, and stores it in the input. The application's GetUniqueKey and TryAggregate
    /// run before anything is written, so their exception leaves no partial change.</summary>
    QualifiedActionId Queue(string name, ulong tenantId, ulong actionId, object? input, ActionPriority priority, Event ev,
        ulong runAttempts = 0, DateTime? queuedAt = null)
    {
        if (TypeOf(name) is { ConsumeOnly: true })
        {
            actionId = Allocate(actionId, input);
            OnFinished(new(tenantId, actionId), name, input, ActionOutcomeKind.Completed, runAttempts, null, null);
            return new(tenantId, actionId);
        }
        var queued = Ambient.Relation<IQueuedActions>();
        var key = (input as IActionInputUnificator)?.GetUniqueKey();
        if (key != null)
        {
            var indexes = Ambient.Relation<IActionInputIndexes>();
            if (indexes.FindByIdOrDefault(tenantId, name, key) is { } index)
            {
                // An entry without its action cannot occur while entries are removed by the stored key; the new
                // action takes it over rather than failing the consume, as it does from an action that stops
                // aggregating.
                if (queued.FindByIdOrDefault(tenantId, index.ActionId) is { } existing)
                {
                    if (input is not IActionInputAggregator aggregator ||
                        existing.IsAggregable && ((IActionInputAggregator)existing.Input!).TryAggregate(aggregator))
                    {
                        existing.LatestInputEventId = ev.EventId;
                        queued.Update(existing);
                        if (actionId == 0) ((IActionInput)input!).ActionId = existing.ActionId;
                        return new(existing.TenantId, existing.ActionId); // its scheduling does not change
                    }
                    existing.IsAggregable = false;
                    queued.Update(existing);
                }
                index.ActionId = actionId = Allocate(actionId, input);
                indexes.Update(index);
            }
            else
                indexes.Insert(new()
                {
                    TenantId = tenantId, Name = name, UniqueKey = key, ActionId = actionId = Allocate(actionId, input)
                });
        }
        actionId = Allocate(actionId, input);
        queued.Insert(new()
        {
            TenantId = tenantId, ActionId = actionId, Name = name, Priority = priority,
            Order = queued.AllocateId(), Input = input, UniqueKey = key, IsAggregable = input is IActionInputAggregator,
            RunAttempts = runAttempts, LatestInputEventId = ev.EventId, QueuedAt = queuedAt ?? ev.When
        });
        Changed(new(tenantId, actionId));
        return new(tenantId, actionId);
    }

    // Removes the row after its handler's final outcome; an unregistered type finishes without a callback.
    // The index goes before the callback, so an input it enqueues does not merge into the finishing action; the row
    // goes after it, so the callback still reads the input's lazy collections.
    void Complete(QueuedAction row, ActionOutcomeKind kind, ulong attempt, object? result, ActionError? error)
    {
        RemoveIndex(row);
        OnFinished(row, kind, attempt, result, error);
        Ambient.Relation<IQueuedActions>().RemoveById(row.TenantId, row.ActionId);
        Changed(new(row.TenantId, row.ActionId));
    }

    static ulong Allocate(ulong actionId, object? input)
    {
        if (actionId != 0) return actionId;
        actionId = Ambient.AllocateId();
        ((IActionInput)input!).ActionId = actionId;
        return actionId;
    }

    void OnFinished(QueuedAction row, ActionOutcomeKind kind, ulong attempt, object? result, ActionError? error) =>
        OnFinished(new(row.TenantId, row.ActionId), row.Name, row.Input, kind, attempt, result, error);

    void OnFinished(QualifiedActionId id, string name, object? input, ActionOutcomeKind kind, ulong attempt,
        object? result, ActionError? error)
    {
        if (TypeOf(name) is not { } type) return;
        try
        {
            type.Finished((IActionInput)input!, kind, attempt, result, error);
        }
        catch (Exception exception) when (!EventPublisherOptions.DefaultIsFatalConsumeException(exception))
        {
            // Rethrowing would roll the outcome back, and the coordinator would publish it again forever.
            OnFinishedFailed?.Invoke(id, kind, exception);
        }
    }

    // Tells a coordinator running on this node, once the batch is visible; replay registers nothing.
    void Changed(QualifiedActionId id)
    {
        if (Changes.Active) Ambient.RegisterPostCommit(() => Changes.Add(id));
    }

    // By the stored key: no application code runs, so a coordinator's start or abandonment cannot fail here.
    static void RemoveIndex(QueuedAction row)
    {
        if (row.UniqueKey is not { } key) return;
        var indexes = Ambient.Relation<IActionInputIndexes>();
        if (indexes.FindByIdOrDefault(row.TenantId, row.Name, key) is { } index && index.ActionId == row.ActionId)
            indexes.RemoveById(row.TenantId, row.Name, key);
    }

    static BackendActionsState State()
    {
        var states = Ambient.Relation<IBackendActionsStates>();
        if (states.FindByIdOrDefault(0) is { } state) return state;
        state = new();
        states.Insert(state);
        return state;
    }

    static Event CurrentConsume() => !Ambient.IsQuery && Ambient.CurrentEvent is { } ev ? ev
        : throw new InvalidOperationException("This runs only inside a consume; use its Async variant in a query scope.");
}

/// <summary>Actions whose rows changed in committed batches, for the coordinator running on this node.</summary>
internal sealed class ActionChanges
{
    /// <summary>Stands for a change of the cluster-wide state rather than of an action.</summary>
    internal static readonly QualifiedActionId Settings = new(ulong.MaxValue, ulong.MaxValue);

    readonly object _lock = new();
    HashSet<QualifiedActionId> _changed = new();
    TaskCompletionSource _signal = new(TaskCreationOptions.RunContinuationsAsynchronously);
    int _subscribers;

    internal bool Active => Volatile.Read(ref _subscribers) != 0;

    internal IDisposable Subscribe()
    {
        Interlocked.Increment(ref _subscribers);
        return new Subscription(this);
    }

    internal void Add(QualifiedActionId id)
    {
        TaskCompletionSource signal;
        lock (_lock)
        {
            _changed.Add(id);
            signal = _signal;
        }
        signal.TrySetResult();
    }

    /// <summary>A task completing at the next change; take it before draining so no change is missed.</summary>
    internal Task Next
    {
        get { lock (_lock) return _signal.Task; }
    }

    internal HashSet<QualifiedActionId> Drain()
    {
        lock (_lock)
        {
            var result = _changed;
            _changed = new();
            if (_signal.Task.IsCompleted) _signal = new(TaskCreationOptions.RunContinuationsAsynchronously);
            return result;
        }
    }

    sealed class Subscription(ActionChanges owner) : IDisposable
    {
        int _disposed;
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0) Interlocked.Decrement(ref owner._subscribers);
        }
    }
}
