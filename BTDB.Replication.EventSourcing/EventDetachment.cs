namespace BTDB.Replication.EventSourcing;

/// <summary>Stops consumption gracefully on a node whose database replication detached, typically a node of an older
/// application generation after the newer one published its schema. Its local database is no longer canonical, and
/// the newer build publishes events this build may not be able to read. When an event cannot be deserialized and the
/// database is detached (or detaches within <see cref="DrainTimeout"/>), the publisher consumes nothing more instead of
/// stopping at once: queries keep working on the local database, every wait for a local consume (pending and later
/// publications, <see cref="EventPublisher.WaitForAppliedAsync"/>) ends with a <see cref="TimeoutException"/>, and
/// after <see cref="DrainTimeout"/> <see cref="EventPublisher.Completion"/> faults with
/// <see cref="EventConsumptionStoppedException"/> so the host restarts or is replaced. Replication readiness already
/// reports a detached node as not ready, so it gets no new requests meanwhile. Without detachment an unreadable event
/// stops the publisher with its deserialization error, as without these options.</summary>
public sealed class EventDetachmentOptions
{
    /// <param name="status">This node's replication status.</param>
    /// <param name="database">The replicated database name the publisher consumes into.</param>
    public EventDetachmentOptions(ReplicationStatus status, string database)
        : this(WaitForDetached(status, database))
    {
    }

    internal EventDetachmentOptions(Func<CancellationToken, Task> waitForDetachedAsync) =>
        WaitForDetachedAsync = waitForDetachedAsync ?? throw new ArgumentNullException(nameof(waitForDetachedAsync));

    /// <summary>How long an unreadable event waits for the database to detach, and then how long requests already
    /// running may finish before <see cref="EventPublisher.Completion"/> faults.</summary>
    public TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(30);

    internal Func<CancellationToken, Task> WaitForDetachedAsync { get; }

    static Func<CancellationToken, Task> WaitForDetached(ReplicationStatus status, string database)
    {
        ArgumentNullException.ThrowIfNull(status);
        ArgumentException.ThrowIfNullOrWhiteSpace(database);
        return cancellation => status.WaitForDetachedAsync(database, cancellation);
    }
}

/// <summary>A detached node stopped consuming at an event this build cannot read (see
/// <see cref="EventDetachmentOptions"/>). Restart the node: its database restores the canonical history.</summary>
public sealed class EventConsumptionStoppedException(ulong eventId, Exception error)
    : Exception($"The database detached and this node stopped consuming at event {eventId}, which it cannot read.", error)
{
    public ulong EventId { get; } = eventId;
}

// Carries the offset of a record whose deserialization failed from the reader to the consumer.
sealed class UnreadableEventException(ulong offset, Exception error) : Exception(error.Message, error)
{
    internal ulong Offset { get; } = offset;
}
