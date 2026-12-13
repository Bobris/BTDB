using System;
using System.Linq;
using System.Text;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

#pragma warning disable CS8620 // Params ReadOnlySpan<T> nullability warnings for direct arguments.

namespace BTDB.SourceGenerator;

enum BackendActionKind
{
    WithResult,
    NoResult,
    ConsumeOnly
}

/// One input a handler handles, with the values registration otherwise reads from the input's attributes.
record BackendActionInfo(
    BackendActionKind Kind,
    string InputType,
    string? ResultType,
    string? Name,
    int Cpu,
    int MaxConcurrent,
    string? ConcurrencyGroup,
    bool SingleRunningPerTenant,
    byte Priority,
    string? Schedule,
    bool InputHasDefaultConstructor);

record BackendActionHandlerInfo(
    string HintName,
    string HandlerType,
    bool HandlerHasDefaultConstructor,
    string? CreateFromServices,
    EquatableArray<BackendActionInfo> Actions);

/// Registers every concrete class implementing BTDB.BackendActions.IActionHandler&lt;TInput, TResult&gt;,
/// BTDB.BackendActions.IActionHandler&lt;TInput&gt; or BTDB.BackendActions.IConsumeActionHandler&lt;TInput&gt; in a
/// module initializer, with its inputs' [BackendAction] and schedule values and an AOT-safe DI factory, so
/// BackendActions.RegisterGenerated needs no reflection.
static class BackendActionsGeneration
{
    const string HelperType = "global::BTDB.BackendActions.GeneratedActions";

    internal static void Register(IncrementalGeneratorInitializationContext context)
    {
        var handlers = context.SyntaxProvider.CreateSyntaxProvider(
                static (node, _) => node is ClassDeclarationSyntax { BaseList: not null },
                static (syntaxContext, cancellation) => Analyze(syntaxContext, cancellation))
            .WithTrackingName("BackendActionHandlers")
            .Where(static handler => handler != null)
            .Select(static (handler, _) => handler!);
        context.RegisterSourceOutput(handlers, static (production, handler) =>
            production.AddSource(handler.HintName, Emit(handler)));
    }

    static BackendActionHandlerInfo? Analyze(GeneratorSyntaxContext syntaxContext, CancellationToken cancellation)
    {
        var handler = HandlerGenerationHelpers.GetEligibleHandler(syntaxContext, cancellation);
        if (handler == null || IsManual(handler)) return null;
        var actions = handler.AllInterfaces
            .Where(i => IsActionHandler(i) || IsConsumeActionHandler(i))
            .Where(i => !HandlerGenerationHelpers.ImplementedByRegisteredBase(handler, i))
            .Select(i => Action(
                IsConsumeActionHandler(i) ? BackendActionKind.ConsumeOnly
                : i.Arity == 2 ? BackendActionKind.WithResult : BackendActionKind.NoResult,
                (INamedTypeSymbol)i.TypeArguments[0],
                i.Arity == 2 ? i.TypeArguments[1] : null))
            .ToArray();
        if (actions.Length == 0) return null;
        var name = handler.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        var hint = "BackendActions." + handler.ToDisplayString().Replace('<', '[').Replace('>', ']') + ".g.cs";
        var (hasDefault, createFromServices) = HandlerGenerationHelpers.AnalyzeConstruction(handler, name, HelperType);
        return new(hint, name, hasDefault, createFromServices, actions);
    }

    static bool IsActionHandler(INamedTypeSymbol type) => type is
    {
        Name: "IActionHandler", Arity: 1 or 2
    } && type.InNamespace("BTDB", "BackendActions");

    static bool IsConsumeActionHandler(INamedTypeSymbol type) => type is
    {
        Name: "IConsumeActionHandler", Arity: 1
    } && type.InNamespace("BTDB", "BackendActions");

    static bool IsManual(INamedTypeSymbol handler) => handler.GetAttributes().Any(a =>
        a.AttributeClass is { Name: "ManualActionHandlerAttribute" } attr &&
        attr.InNamespace("BTDB", "BackendActions"));

    static BackendActionInfo Action(BackendActionKind kind, INamedTypeSymbol input, ITypeSymbol? result)
    {
        string? name = null, group = null, schedule = null;
        int cpu = 100, maxConcurrent = 0;
        var single = false;
        byte priority = 4; // ActionPriority.Normal
        foreach (var attribute in input.GetAttributes())
        {
            if (attribute.AttributeClass is not { } attributeClass) continue;
            if (attributeClass.Name == "BackendActionAttribute" && attributeClass.InNamespace("BTDB", "BackendActions"))
            {
                foreach (var argument in attribute.NamedArguments)
                    switch (argument.Key)
                    {
                        case "Name": name = argument.Value.Value as string; break;
                        case "Cpu": cpu = (int)argument.Value.Value!; break;
                        case "MaxConcurrent": maxConcurrent = (int)argument.Value.Value!; break;
                        case "ConcurrencyGroup": group = argument.Value.Value as string; break;
                        case "SingleRunningPerTenant": single = (bool)argument.Value.Value!; break;
                        case "Priority": priority = Convert.ToByte(argument.Value.Value); break;
                    }
            }
            else if (IsSchedule(attributeClass))
                schedule = Construct(attribute);
        }
        return new(kind, input.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat),
            result?.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat), name, cpu, maxConcurrent, group, single,
            priority, schedule, HandlerGenerationHelpers.HasDefaultConstructor(input));
    }

    static bool IsSchedule(INamedTypeSymbol attribute)
    {
        for (var type = attribute.BaseType; type != null; type = type.BaseType)
            if (type.Name == "ActionScheduleAttribute" && type.InNamespace("BTDB", "BackendActions"))
                return true;
        return false;
    }

    // The attribute's construction as an expression, with its constructor and named arguments.
    static string Construct(AttributeData attribute)
    {
        var code = new StringBuilder("new ")
            .Append(attribute.AttributeClass!.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat)).Append('(')
            .Append(string.Join(", ", attribute.ConstructorArguments.Select(a => a.ToCSharpString()))).Append(')');
        if (attribute.NamedArguments.Length != 0)
            code.Append(" { ")
                .Append(string.Join(", ", attribute.NamedArguments.Select(a => a.Key + " = " + a.Value.ToCSharpString())))
                .Append(" }");
        return code.ToString();
    }

    static string Literal(string? value) => value == null ? "null"
        : "\"" + value.Replace("\\", "\\\\").Replace("\"", "\\\"") + "\"";

    static string Emit(BackendActionHandlerInfo handler)
    {
        var code = new StringBuilder();
        var factoryExpr = HandlerGenerationHelpers.EmitRegistrationHeader(code, "BTDB.BackendActions.Generated",
            handler.Actions.Count, handler.CreateFromServices);
        var defaultCtor = handler.HandlerHasDefaultConstructor ? "static () => new " + handler.HandlerType + "()" : "null";
        foreach (var action in handler.Actions)
        {
            if (action.Kind == BackendActionKind.ConsumeOnly)
                code.Append("        global::BTDB.BackendActions.GeneratedActions.Add(new global::BTDB.BackendActions.GeneratedConsumeAction<")
                    .Append(action.InputType).Append(">(\n");
            else if (action.Kind == BackendActionKind.NoResult)
                code.Append("        global::BTDB.BackendActions.GeneratedActions.Add(new global::BTDB.BackendActions.GeneratedAction<")
                    .Append(action.InputType).Append(">(\n");
            else
                code.Append("        global::BTDB.BackendActions.GeneratedActions.Add(new global::BTDB.BackendActions.GeneratedAction<")
                    .Append(action.InputType).Append(", ").Append(action.ResultType).Append(">(\n");
            code.Append("            typeof(").Append(handler.HandlerType).Append("), ").Append(Literal(action.Name))
                .Append(", ").Append(action.Cpu).Append(", ").Append(action.MaxConcurrent).Append(", ")
                .Append(Literal(action.ConcurrencyGroup)).Append(", ").Append(action.SingleRunningPerTenant ? "true" : "false")
                .Append(", (global::BTDB.BackendActions.ActionPriority)").Append(action.Priority).Append(",\n");
            code.Append("            ").Append(action.Schedule ?? "null").Append(",\n");
            code.Append("            ").Append(action.InputHasDefaultConstructor ? "static () => new " + action.InputType + "()" : "null")
                .Append(",\n");
            code.Append("            ").Append(defaultCtor).Append(",\n");
            code.Append("            ").Append(factoryExpr).Append("));\n");
        }
        code.Append("    }\n}\n");
        return code.ToString();
    }
}
