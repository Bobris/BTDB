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
    const string Namespace = "BTDB.BackendActions";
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
        if (syntaxContext.SemanticModel.GetDeclaredSymbol(syntaxContext.Node, cancellation) is not INamedTypeSymbol
            handler)
            return null;
        // The syntax provider visits declarations with a base list, which need not include the first partial one.
        // Analyze the first eligible declaration only, even when several parts declare interfaces.
        if (handler.DeclaringSyntaxReferences.Length > 1 &&
            handler.DeclaringSyntaxReferences.Select(r => r.GetSyntax(cancellation))
                .OfType<ClassDeclarationSyntax>().First(d => d.BaseList != null) != syntaxContext.Node)
            return null;
        if (handler.IsAbstract || handler.IsStatic || handler.IsGenericType || !Accessible(handler)) return null;
        var actions = handler.AllInterfaces
            .Where(i => IsActionHandler(i) || IsConsumeActionHandler(i))
            .Where(i => !ImplementedByRegisteredBase(handler, i))
            .Select(i => Action(
                IsConsumeActionHandler(i) ? BackendActionKind.ConsumeOnly
                : i.Arity == 2 ? BackendActionKind.WithResult : BackendActionKind.NoResult,
                (INamedTypeSymbol)i.TypeArguments[0],
                i.Arity == 2 ? i.TypeArguments[1] : null))
            .ToArray();
        if (actions.Length == 0) return null;
        var name = handler.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        var hint = "BackendActions." + handler.ToDisplayString().Replace('<', '[').Replace('>', ']') + ".g.cs";
        var hasDefault = HasDefaultConstructor(handler) && !HasRequiredMembers(handler);
        return new(hint, name, hasDefault, BuildServiceFactory(handler, HelperType), actions);
    }

    static bool IsActionHandler(INamedTypeSymbol type) => type is
    {
        Name: "IActionHandler", Arity: 1 or 2, ContainingNamespace: var ns
    } && ns.ToDisplayString() == Namespace;

    static bool IsConsumeActionHandler(INamedTypeSymbol type) => type is
    {
        Name: "IConsumeActionHandler", Arity: 1, ContainingNamespace: var ns
    } && ns.ToDisplayString() == Namespace;

    // A concrete, non-generic base class that implements the interface itself gets the registration instead.
    internal static bool ImplementedByRegisteredBase(INamedTypeSymbol handler, INamedTypeSymbol implemented)
    {
        for (var type = handler.BaseType; type != null; type = type.BaseType)
            if (!type.IsAbstract && !type.IsGenericType && type.AllInterfaces.Contains(implemented, SymbolEqualityComparer.Default))
                return true;
        return false;
    }

    internal static bool Accessible(INamedTypeSymbol type)
    {
        for (ISymbol? current = type; current is INamedTypeSymbol named; current = named.ContainingType)
            if (named.DeclaredAccessibility is not (Accessibility.Public or Accessibility.Internal))
                return false;
        return true;
    }

    internal static bool AccessibleFrom(ITypeSymbol type, IAssemblySymbol assembly)
    {
        switch (type)
        {
            case IArrayTypeSymbol array:
                return AccessibleFrom(array.ElementType, assembly);
            case INamedTypeSymbol named:
                if (named.TypeKind == TypeKind.Error) return false;
                for (ISymbol? current = named; current is INamedTypeSymbol containing; current = containing.ContainingType)
                {
                    var accessible = containing.DeclaredAccessibility == Accessibility.Public ||
                                     containing.DeclaredAccessibility is Accessibility.Internal or Accessibility.ProtectedOrInternal &&
                                     SymbolEqualityComparer.Default.Equals(containing.ContainingAssembly, assembly);
                    if (!accessible) return false;
                }
                foreach (var arg in named.TypeArguments)
                    if (!AccessibleFrom(arg, assembly)) return false;
                return true;
            default:
                return false;
        }
    }

    internal static bool HasDefaultConstructor(INamedTypeSymbol type) => type.InstanceConstructors.Any(c =>
        c.Parameters.Length == 0 && c.DeclaredAccessibility is Accessibility.Public or Accessibility.Internal);

    internal static bool HasRequiredMembers(INamedTypeSymbol type)
    {
        for (var current = type; current != null; current = current.BaseType)
            foreach (var member in current.GetMembers())
                if (member is IPropertySymbol { IsRequired: true } or IFieldSymbol { IsRequired: true })
                    return true;
        return false;
    }

    internal static string? BuildServiceFactory(INamedTypeSymbol handler, string helperType)
    {
        if (HasRequiredMembers(handler)) return null;
        var handlerName = handler.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
        if (HasDefaultConstructor(handler))
            return "static _ => new " + handlerName + "()";
        var usable = handler.InstanceConstructors
            .Where(c => c.DeclaredAccessibility is Accessibility.Public or Accessibility.Internal)
            .ToArray();
        if (usable.Length != 1) return null;
        var ctor = usable[0];
        if (ctor.Parameters.Any(p =>
                p.RefKind != RefKind.None || p.Type.IsRefLikeType || !AccessibleFrom(p.Type, handler.ContainingAssembly)))
            return null;
        var args = new string[ctor.Parameters.Length];
        for (var i = 0; i < ctor.Parameters.Length; i++)
        {
            var p = ctor.Parameters[i];
            var typeName = p.Type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);
            var isNullableRef = p.Type.IsReferenceType && p.NullableAnnotation == NullableAnnotation.Annotated;
            if (p.HasExplicitDefaultValue)
            {
                var argType = isNullableRef ? typeName + "?" : typeName;
                var literal = CSharpSyntaxUtilities.FormatLiteral(p.ExplicitDefaultValue, new(p.Type));
                args[i] = helperType + ".ResolveOrDefault<" + argType + ">(sp, " + literal + ")";
            }
            else if (isNullableRef)
            {
                args[i] = "(" + typeName + "?)sp.GetService(typeof(" + typeName + "))";
            }
            else
            {
                args[i] = helperType + ".Resolve<" + typeName + ">(sp)";
            }
        }
        return "static sp => new " + handlerName + "(" + string.Join(", ", args) + ")";
    }

    static BackendActionInfo Action(BackendActionKind kind, INamedTypeSymbol input, ITypeSymbol? result)
    {
        string? name = null, group = null, schedule = null;
        int cpu = 100, maxConcurrent = 0;
        var single = false;
        byte priority = 4; // ActionPriority.Normal
        foreach (var attribute in input.GetAttributes())
        {
            if (attribute.AttributeClass is not { } attributeClass) continue;
            if (attributeClass.Name == "BackendActionAttribute" && attributeClass.ContainingNamespace.ToDisplayString() == Namespace)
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
            priority, schedule, HasDefaultConstructor(input));
    }

    static bool IsSchedule(INamedTypeSymbol attribute)
    {
        for (var type = attribute.BaseType; type != null; type = type.BaseType)
            if (type.Name == "ActionScheduleAttribute" && type.ContainingNamespace.ToDisplayString() == Namespace)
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
        code.Append("// <auto-generated/>\n#nullable enable\n\nnamespace BTDB.BackendActions.Generated;\n\n");
        code.Append("file static class Registration\n{\n");
        code.Append("    [global::System.Runtime.CompilerServices.ModuleInitializer]\n");
        code.Append("    internal static void Register()\n    {\n");
        var sharedFactory = handler.Actions.Count > 1 && handler.CreateFromServices != null;
        if (sharedFactory)
            code.Append("        global::System.Func<global::System.IServiceProvider, object> createFromServices = ")
                .Append(handler.CreateFromServices).Append(";\n");
        var factoryExpr = sharedFactory ? "createFromServices" : handler.CreateFromServices ?? "null";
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
            code.Append("            ").Append(handler.HandlerHasDefaultConstructor
                ? "static () => new " + handler.HandlerType + "()" : "null").Append(",\n");
            code.Append("            ").Append(factoryExpr).Append("));\n");
        }
        code.Append("    }\n}\n");
        return code.ToString();
    }
}
