namespace BTDB.Replication.EventSourcing;

[Generate]
public class Event
{
    /// <summary>EventLog offset plus one; zero during publication and validation.</summary>
    public ulong EventId { get; set; }
    /// <summary>UTC publication time, serialized once and shared by every consumer.</summary>
    public DateTime When { get; set; }
}

public class PureEvent : Event;

public class EventWithResult<TResult> : Event where TResult : class;

public interface IEventHandler<in TEvent> where TEvent : PureEvent
{
    void Validate(TEvent ev) { }
    void Consume(TEvent ev);
}

public interface IEventHandler<in TEvent, out TResult>
    where TEvent : EventWithResult<TResult> where TResult : class
{
    /// <summary>Null accepts the event; a result rejects publication and is returned to the caller.</summary>
    TResult? Validate(TEvent ev) => default;
    TResult Consume(TEvent ev);
}

/// <summary>Excludes an event handler class from <see cref="EventDispatcher.RegisterGenerated"/>, when it is registered
/// explicitly instead.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class ManualEventHandlerAttribute : Attribute;

public interface IEventPublisher
{
    ValueTask PublishAsync(PureEvent ev, CancellationToken cancellation = default);
    Task<TResult> PublishAndWaitAsync<TResult>(EventWithResult<TResult> ev, CancellationToken cancellation = default)
        where TResult : class;
    /// <summary>Completes once this node's database made <paramref name="eventId"/> visible.</summary>
    Task WaitForAppliedAsync(ulong eventId, CancellationToken cancellation = default);
    /// <summary>Completes once this node's database made visible every event the data topic had accepted when the call
    /// started, refreshes the caller's query scope and returns that event ID (0 while the topic is empty). Every
    /// publication that returned on any node before the call is then visible on this node. Call it before a read
    /// that must not miss a write made through another node.</summary>
    ValueTask<ulong> CatchUpAsync(CancellationToken cancellation = default);
}
