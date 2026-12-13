using System.Linq;
using System.Text;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;

#pragma warning disable CS8620 // Params ReadOnlySpan<T> nullability warnings for direct arguments.

namespace BTDB.SourceGenerator;

/// Shared analysis and factory-generation helpers for module-initializer handler registrations
/// (<see cref="BackendActionsGeneration"/> and <see cref="EventHandlersGeneration"/>).
static class HandlerGenerationHelpers
{
    internal static INamedTypeSymbol? GetEligibleHandler(GeneratorSyntaxContext syntaxContext,
        CancellationToken cancellation)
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
        if (handler.IsAbstract || handler.IsStatic || handler.IsGenericType || !Accessible(handler))
            return null;
        return handler;
    }

    // A concrete, non-generic base class that implements the interface itself gets the registration instead.
    internal static bool ImplementedByRegisteredBase(INamedTypeSymbol handler, INamedTypeSymbol implemented)
    {
        for (var type = handler.BaseType; type != null; type = type.BaseType)
            if (!type.IsAbstract && !type.IsGenericType &&
                type.AllInterfaces.Contains(implemented, SymbolEqualityComparer.Default))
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

    internal static (bool HasDefaultConstructor, string? CreateFromServices) AnalyzeConstruction(
        INamedTypeSymbol handler, string handlerName, string helperType)
    {
        if (HasRequiredMembers(handler)) return (false, null);
        var usable = handler.InstanceConstructors
            .Where(c => c.DeclaredAccessibility is Accessibility.Public or Accessibility.Internal)
            .ToArray();
        var hasDefault = usable.Any(c => c.Parameters.Length == 0);
        return (hasDefault, BuildServiceFactory(handler, handlerName, usable, hasDefault, helperType));
    }

    static string? BuildServiceFactory(INamedTypeSymbol handler, string handlerName, IMethodSymbol[] usable,
        bool hasDefault, string helperType)
    {
        var marked = usable.Where(HasActivatorUtilitiesConstructor).ToArray();
        IMethodSymbol? ctor;
        if (marked.Length == 1)
        {
            ctor = marked[0];
        }
        else if (marked.Length > 1)
        {
            return null;
        }
        else if (usable.Length == 1)
        {
            ctor = usable[0];
        }
        else if (hasDefault)
        {
            return "static _ => new " + handlerName + "()";
        }
        else
        {
            return null;
        }
        if (ctor.Parameters.Length == 0)
            return "static _ => new " + handlerName + "()";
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
                var literal = CSharpSyntaxUtilities.FormatLiteral(p.ExplicitDefaultValue, typeName);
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

    static bool HasActivatorUtilitiesConstructor(IMethodSymbol ctor) => ctor.GetAttributes().Any(a =>
        a.AttributeClass is { Name: "ActivatorUtilitiesConstructorAttribute" } attr &&
        attr.InNamespace("Microsoft", "Extensions", "DependencyInjection"));

    internal static string EmitRegistrationHeader(StringBuilder code, string generatedNamespace, int entryCount,
        string? createFromServices)
    {
        code.Append("// <auto-generated/>\n#nullable enable\n\nnamespace ").Append(generatedNamespace).Append(";\n\n");
        code.Append("file static class Registration\n{\n");
        code.Append("    [global::System.Runtime.CompilerServices.ModuleInitializer]\n");
        code.Append("    internal static void Register()\n    {\n");
        var sharedFactory = entryCount > 1 && createFromServices != null;
        if (sharedFactory)
            code.Append("        global::System.Func<global::System.IServiceProvider, object> createFromServices = ")
                .Append(createFromServices).Append(";\n");
        return sharedFactory ? "createFromServices" : createFromServices ?? "null";
    }
}
