using Xunit;

namespace BTDB.Replication.EventSourcing.Test;

public class GenPure : PureEvent
{
    public string Value { get; set; } = "";
}

public class GenResult
{
    public string Echo { get; set; } = "";
}

public class GenQuery : EventWithResult<GenResult>
{
    public string Value { get; set; } = "";
}

public class GenDep(string prefix)
{
    public string Prefix { get; } = prefix;
}

public sealed class GenCombinedHandler : IEventHandler<GenPure>, IEventHandler<GenQuery, GenResult>
{
    public int Calls;
    public void Consume(GenPure ev) => Calls++;
    public GenResult Consume(GenQuery ev) { Calls++; return new() { Echo = ev.Value }; }
}

public sealed class GenDependentHandler(GenDep dep, int factor = 2) : IEventHandler<GenQuery, GenResult>
{
    public GenResult Consume(GenQuery ev) => new() { Echo = $"{dep.Prefix}:{ev.Value}:{factor}" };
}

[ManualEventHandler]
public sealed class GenManualHandler : IEventHandler<GenPure>
{
    public void Consume(GenPure ev) { }
}

public class GeneratedEventHandlersTest
{
    [Fact]
    public void RegisterGeneratedRegistersPureAndResultEventsWithOneInstanceAndDefaultValidate()
    {
        var dispatcher = new EventDispatcher().RegisterGenerated(include: type => type == typeof(GenCombinedHandler));
        Assert.Null(dispatcher.Validate(new GenPure { Value = "a" }));
        Assert.Null(dispatcher.Validate(new GenQuery { Value = "b" }));
        dispatcher.Consume(new GenPure { Value = "a" });
        var result = Assert.IsType<GenResult>(dispatcher.Consume(new GenQuery { Value = "b" }));
        Assert.Equal("b", result.Echo);
    }

    [Fact]
    public void GeneratedServiceFactoryResolvesDependenciesAndDefaults()
    {
        var entry = Assert.Single(GeneratedEventHandlers.All, h => h.HandlerType == typeof(GenDependentHandler));
        Assert.Null(entry.CreateHandler);
        Assert.NotNull(entry.CreateFromServices);
        var services = new SingleServiceProvider(new GenDep("hi"));
        var handler = Assert.IsType<GenDependentHandler>(entry.CreateFromServices!(services));
        Assert.Equal("hi:ok:2", handler.Consume(new GenQuery { Value = "ok" }).Echo);
    }

    [Fact]
    public void ManualEventHandlerIsExcludedFromGeneratedHandlers()
    {
        Assert.DoesNotContain(GeneratedEventHandlers.All, h => h.HandlerType == typeof(GenManualHandler));
    }

    [Fact]
    public void HandlerWithoutParameterlessConstructorNeedsFactory()
    {
        var error = Assert.Throws<InvalidOperationException>(() =>
            new EventDispatcher().RegisterGenerated(include: type => type == typeof(GenDependentHandler)));
        Assert.Contains(nameof(GenDependentHandler), error.Message);
    }

    sealed class SingleServiceProvider(object instance) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == instance.GetType() ? instance : null;
    }
}
