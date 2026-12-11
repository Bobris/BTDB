using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;

namespace BTDB.BackendActions;

/// <summary>What registration needs to know about an action type: its <see cref="BackendActionAttribute"/> values,
/// its schedule and how to create its input for a scheduled start.</summary>
internal sealed record ActionMetadata(string? Name, int Cpu, int MaxConcurrent, string? ConcurrencyGroup,
    bool SingleRunningPerTenant, ActionPriority Priority, ActionScheduleAttribute? Schedule, Func<IActionInput>? Create)
{
    // Hand registration of an input the source generator did not see.
    internal static ActionMetadata Reflect<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)] TInput>()
        where TInput : IActionInput
    {
        var attribute = (BackendActionAttribute?)Attribute.GetCustomAttribute(typeof(TInput), typeof(BackendActionAttribute))
                        ?? new BackendActionAttribute();
        var schedule = (ActionScheduleAttribute?)Attribute.GetCustomAttribute(typeof(TInput), typeof(ActionScheduleAttribute));
        var create = typeof(TInput).GetConstructor(Type.EmptyTypes) == null ? null
            : (Func<IActionInput>)(() => (IActionInput)Activator.CreateInstance(typeof(TInput))!);
        return new(attribute.Name, attribute.Cpu, attribute.MaxConcurrent, attribute.ConcurrencyGroup,
            attribute.SingleRunningPerTenant, attribute.Priority, schedule, create);
    }
}

/// <summary>An action handler the source generator found; generated module initializers add one per handler and
/// input to <see cref="GeneratedActions"/>.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public abstract class GeneratedAction
{
    private protected GeneratedAction(Type handlerType, Type inputType, Func<object>? createHandler,
        Func<IServiceProvider, object>? createFromServices)
    {
        HandlerType = handlerType;
        InputType = inputType;
        CreateHandler = createHandler;
        CreateFromServices = createFromServices;
    }

    public Type HandlerType { get; }
    public Type InputType { get; }
    /// <summary>The handler's parameterless constructor, when it has an accessible one.</summary>
    public Func<object>? CreateHandler { get; }
    /// <summary>Constructs the handler by resolving its constructor parameters from an <see cref="IServiceProvider"/>,
    /// when it has a single unambiguous accessible constructor.</summary>
    public Func<IServiceProvider, object>? CreateFromServices { get; }
    internal abstract ActionMetadata Metadata { get; }
    internal abstract void RegisterTo(BackendActions actions, Func<Type, object>? handlers,
        Dictionary<Type, object> instances);

    private protected object ResolveHandler(Func<Type, object>? handlers, Dictionary<Type, object> instances)
    {
        if (handlers?.Invoke(HandlerType) is { } fromFactory) return fromFactory;
        if (instances.TryGetValue(HandlerType, out var existing)) return existing;
        if (CreateHandler != null)
        {
            var created = CreateHandler();
            instances[HandlerType] = created;
            return created;
        }
        throw new InvalidOperationException(
            $"Handler {HandlerType.FullName} has no parameterless constructor; pass a handler factory.");
    }
}

[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class GeneratedAction<TInput, TResult>(Type handlerType, string? name, int cpu, int maxConcurrent,
    string? concurrencyGroup, bool singleRunningPerTenant, ActionPriority priority, ActionScheduleAttribute? schedule,
    Func<TInput>? createInput, Func<object>? createHandler, Func<IServiceProvider, object>? createFromServices = null)
    : GeneratedAction(handlerType, typeof(TInput), createHandler, createFromServices)
    where TInput : ActionInput<TResult> where TResult : class
{
    internal override ActionMetadata Metadata { get; } = new(name, cpu, maxConcurrent, concurrencyGroup,
        singleRunningPerTenant, priority, schedule, createInput == null ? null : () => createInput());

    internal override void RegisterTo(BackendActions actions, Func<Type, object>? handlers,
        Dictionary<Type, object> instances) =>
        actions.Register((IActionHandler<TInput, TResult>)ResolveHandler(handlers, instances), Metadata);
}

[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class GeneratedAction<TInput>(Type handlerType, string? name, int cpu, int maxConcurrent,
    string? concurrencyGroup, bool singleRunningPerTenant, ActionPriority priority, ActionScheduleAttribute? schedule,
    Func<TInput>? createInput, Func<object>? createHandler, Func<IServiceProvider, object>? createFromServices = null)
    : GeneratedAction(handlerType, typeof(TInput), createHandler, createFromServices)
    where TInput : ActionInput
{
    internal override ActionMetadata Metadata { get; } = new(name, cpu, maxConcurrent, concurrencyGroup,
        singleRunningPerTenant, priority, schedule, createInput == null ? null : () => createInput());

    internal override void RegisterTo(BackendActions actions, Func<Type, object>? handlers,
        Dictionary<Type, object> instances) =>
        actions.Register((IActionHandler<TInput>)ResolveHandler(handlers, instances), Metadata);
}

[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class GeneratedConsumeAction<TInput>(Type handlerType, string? name, int cpu, int maxConcurrent,
    string? concurrencyGroup, bool singleRunningPerTenant, ActionPriority priority, ActionScheduleAttribute? schedule,
    Func<TInput>? createInput, Func<object>? createHandler, Func<IServiceProvider, object>? createFromServices = null)
    : GeneratedAction(handlerType, typeof(TInput), createHandler, createFromServices)
    where TInput : ActionInput
{
    internal override ActionMetadata Metadata { get; } = new(name, cpu, maxConcurrent, concurrencyGroup,
        singleRunningPerTenant, priority, schedule, createInput == null ? null : () => createInput());

    internal override void RegisterTo(BackendActions actions, Func<Type, object>? handlers,
        Dictionary<Type, object> instances) =>
        actions.Register((IConsumeActionHandler<TInput>)ResolveHandler(handlers, instances), Metadata);
}

/// <summary>The handlers the source generator found in every loaded assembly.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class GeneratedActions
{
    static readonly Lock Lock = new();
    static readonly List<GeneratedAction> Actions = new();

    /// <summary>Called by generated module initializers.</summary>
    public static void Add(GeneratedAction action)
    {
        ArgumentNullException.ThrowIfNull(action);
        lock (Lock) Actions.Add(action);
    }

    public static IReadOnlyList<GeneratedAction> All
    {
        get { lock (Lock) return Actions.ToArray(); }
    }

    public static T Resolve<T>(IServiceProvider services) =>
        (T)(services.GetService(typeof(T)) ?? throw new InvalidOperationException(
            $"No service for type '{typeof(T).FullName}' has been registered."));

    public static T ResolveOrDefault<T>(IServiceProvider services, T defaultValue) =>
        services.GetService(typeof(T)) is T value ? value : defaultValue;

    internal static ActionMetadata? Metadata<TInput, TResult>() where TInput : ActionInput<TResult> where TResult : class
    {
        lock (Lock) return Actions.FirstOrDefault(a => a.InputType == typeof(TInput))?.Metadata;
    }
}
