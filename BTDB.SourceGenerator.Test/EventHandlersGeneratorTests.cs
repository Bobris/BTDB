using System.Threading.Tasks;
using Xunit;

namespace BTDB.SourceGenerator.Tests;

public class EventHandlersGeneratorTests : GeneratorTestsBase
{
    [Fact]
    public Task VerifyEventHandlersAreRegisteredWithServiceFactories()
    {
        return VerifySourceGenerator("""
            using BTDB.Replication.EventSourcing;

            namespace TestNamespace;

            public class Ping : PureEvent;

            public class Created
            {
                public ulong Id { get; set; }
            }

            public class Create : EventWithResult<Created>
            {
                public string Name { get; set; } = "";
            }

            public class Service;
            public class OptionalService;

            public sealed class PingHandler : IEventHandler<Ping>
            {
                public void Consume(Ping ev) { }
            }

            public sealed class MultiHandler(Service service, OptionalService? optional = null, int retries = 3)
                : IEventHandler<Ping>, IEventHandler<Create, Created>
            {
                public void Consume(Ping ev) { _ = (service, optional, retries); }
                public Created Consume(Create ev) => new() { Id = 1 };
            }

            [ManualEventHandler]
            public sealed class SkippedManualHandler : IEventHandler<Ping>
            {
                public void Consume(Ping ev) { }
            }

            public abstract class BaseHandler : IEventHandler<Ping>
            {
                public void Consume(Ping ev) { }
            }

            public class GenericHandler<T> : IEventHandler<Ping>
            {
                public void Consume(Ping ev) { }
            }

            public class Outer
            {
                class PrivateHandler : IEventHandler<Ping>
                {
                    public void Consume(Ping ev) { }
                }
            }
            """);
    }
}
