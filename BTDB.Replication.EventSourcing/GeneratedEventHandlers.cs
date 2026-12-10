using System.ComponentModel;

namespace BTDB.Replication.EventSourcing;

/// <summary>An event handler the source generator found; generated module initializers add one per handler and
/// event to <see cref="GeneratedEventHandlers"/>.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public abstract class GeneratedEventHandler
{
    private protected GeneratedEventHandler(Type handlerType, Type eventType, Func<object>? createHandler,
        Func<IServiceProvider, object>? createFromServices)
    {
        HandlerType = handlerType;
        EventType = eventType;
        CreateHandler = createHandler;
        CreateFromServices = createFromServices;
    }

    public Type HandlerType { get; }
    public Type EventType { get; }

    /// <summary>The handler's parameterless constructor, when it has an accessible one.</summary>
    public Func<object>? CreateHandler { get; }

    /// <summary>Constructs the handler by resolving its constructor parameters from an <see cref="IServiceProvider"/>,
    /// when it has a single unambiguous accessible constructor.</summary>
    public Func<IServiceProvider, object>? CreateFromServices { get; }

    internal abstract void RegisterTo(EventDispatcher dispatcher, Func<Type, object>? handlers,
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
public sealed class GeneratedEventHandler<TEvent>(Type handlerType, Func<object>? createHandler,
    Func<IServiceProvider, object>? createFromServices = null)
    : GeneratedEventHandler(handlerType, typeof(TEvent), createHandler, createFromServices)
    where TEvent : PureEvent
{
    internal override void RegisterTo(EventDispatcher dispatcher, Func<Type, object>? handlers,
        Dictionary<Type, object> instances) =>
        dispatcher.Register((IEventHandler<TEvent>)ResolveHandler(handlers, instances));
}

[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class GeneratedEventHandler<TEvent, TResult>(Type handlerType, Func<object>? createHandler,
    Func<IServiceProvider, object>? createFromServices = null)
    : GeneratedEventHandler(handlerType, typeof(TEvent), createHandler, createFromServices)
    where TEvent : EventWithResult<TResult> where TResult : class
{
    internal override void RegisterTo(EventDispatcher dispatcher, Func<Type, object>? handlers,
        Dictionary<Type, object> instances) =>
        dispatcher.Register((IEventHandler<TEvent, TResult>)ResolveHandler(handlers, instances));
}

/// <summary>The event handlers the source generator found in every loaded assembly.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class GeneratedEventHandlers
{
    static readonly Lock Lock = new();
    static readonly List<GeneratedEventHandler> Handlers = new();

    /// <summary>Called by generated module initializers.</summary>
    public static void Add(GeneratedEventHandler handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        lock (Lock) Handlers.Add(handler);
    }

    public static IReadOnlyList<GeneratedEventHandler> All
    {
        get { lock (Lock) return Handlers.ToArray(); }
    }

    public static T Resolve<T>(IServiceProvider services) =>
        (T)(services.GetService(typeof(T)) ?? throw new InvalidOperationException(
            $"No service for type '{typeof(T).FullName}' has been registered."));

    public static T ResolveOrDefault<T>(IServiceProvider services, T defaultValue) =>
        services.GetService(typeof(T)) is T value ? value : defaultValue;
}
