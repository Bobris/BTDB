using System.Linq;
using System.Text;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;

#pragma warning disable CS8620 // Params ReadOnlySpan<T> nullability warnings for direct arguments.

namespace BTDB.SourceGenerator;

record EventHandlerEntryInfo(string EventType, string? ResultType);

record EventHandlerInfo(
    string HintName,
    string HandlerType,
    bool HandlerHasDefaultConstructor,
    string? CreateFromServices,
    EquatableArray<EventHandlerEntryInfo> Events);

/// Registers every concrete class implementing BTDB.Replication.EventSourcing.IEventHandler&lt;TEvent&gt; or
/// IEventHandler&lt;TEvent, TResult&gt; in a module initializer, with an AOT-safe DI factory, so
/// EventDispatcher.RegisterGenerated needs no reflection. Classes with [ManualEventHandler] are skipped.
static class EventHandlersGeneration
{
    const string HelperType = "global::BTDB.Replication.EventSourcing.GeneratedEventHandlers";

    internal static void Register(IncrementalGeneratorInitializationContext context)
    {
        var handlers = context.SyntaxProvider.CreateSyntaxProvider(
                static (node, _) => node is ClassDeclarationSyntax { BaseList: not null },
                static (syntaxContext, cancellation) => Analyze(syntaxContext, cancellation))
            .WithTrackingName("EventHandlers")
            .Where(static handler => handler != null)
            .Select(static (handler, _) => handler!);
        context.RegisterSourceOutput(handlers, static (production, handler) =>
            production.AddSource(handler.HintName, Emit(handler)));
    }

    static EventHandlerInfo? Analyze(GeneratorSyntaxContext syntaxContext, CancellationToken cancellation)
    {
        var handler = HandlerGenerationHelpers.GetEligibleHandler(syntaxContext, cancellation);
        if (handler == null || IsManual(handler)) return null;
        var events = handler.AllInterfaces
            .Where(IsEventHandler)
            .Where(i => !HandlerGenerationHelpers.ImplementedByRegisteredBase(handler, i))
            .Select(i => new EventHandlerEntryInfo(
                i.TypeArguments[0].ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
                i.Arity == 2 ? i.TypeArguments[1].ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) : null))
            .ToArray();
        if (events.Length == 0) return null;
        var name = handler.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        var hint = "EventHandlers." + handler.ToDisplayString().Replace('<', '[').Replace('>', ']') + ".g.cs";
        var (hasDefault, createFromServices) = HandlerGenerationHelpers.AnalyzeConstruction(handler, name, HelperType);
        return new(hint, name, hasDefault, createFromServices, events);
    }

    static bool IsEventHandler(INamedTypeSymbol type) => type is
    {
        Name: "IEventHandler", Arity: 1 or 2
    } && type.InNamespace("BTDB", "Replication", "EventSourcing");

    static bool IsManual(INamedTypeSymbol handler) => handler.GetAttributes().Any(a =>
        a.AttributeClass is { Name: "ManualEventHandlerAttribute" } attr &&
        attr.InNamespace("BTDB", "Replication", "EventSourcing"));

    static string Emit(EventHandlerInfo handler)
    {
        var code = new StringBuilder();
        var factoryExpr = HandlerGenerationHelpers.EmitRegistrationHeader(code,
            "BTDB.Replication.EventSourcing.Generated", handler.Events.Count, handler.CreateFromServices);
        var defaultCtor = handler.HandlerHasDefaultConstructor ? "static () => new " + handler.HandlerType + "()" : "null";
        foreach (var ev in handler.Events)
        {
            if (ev.ResultType == null)
                code.Append("        global::BTDB.Replication.EventSourcing.GeneratedEventHandlers.Add(new global::BTDB.Replication.EventSourcing.GeneratedEventHandler<")
                    .Append(ev.EventType).Append(">(\n");
            else
                code.Append("        global::BTDB.Replication.EventSourcing.GeneratedEventHandlers.Add(new global::BTDB.Replication.EventSourcing.GeneratedEventHandler<")
                    .Append(ev.EventType).Append(", ").Append(ev.ResultType).Append(">(\n");
            code.Append("            typeof(").Append(handler.HandlerType).Append("),\n");
            code.Append("            ").Append(defaultCtor).Append(",\n");
            code.Append("            ").Append(factoryExpr).Append("));\n");
        }
        code.Append("    }\n}\n");
        return code.ToString();
    }
}
