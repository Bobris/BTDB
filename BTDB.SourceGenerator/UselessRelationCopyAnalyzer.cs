using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

#pragma warning disable CS8620 // Params ReadOnlySpan<T> nullability warnings for direct arguments.

namespace BTDB.SourceGenerator;

/// Warns of <c>foreach (var row in relation.ToList())</c>: rows may be updated and removed while they are enumerated,
/// so the copy only loads all of them into memory. It reports a copy only when the loop body visibly does nothing that
/// could make the loop behave differently without it; anything it cannot see into keeps it quiet.
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class UselessRelationCopyAnalyzer : DiagnosticAnalyzer
{
    public const string DiagnosticId = "BTDB0060";

#pragma warning disable RS2008 // The package does not track its diagnostics in analyzer release files.
    static readonly DiagnosticDescriptor Rule = new(DiagnosticId, "Useless copy of relation rows",
        "'{0}' is not needed: the rows can be updated or removed while they are enumerated, and the copy loads all of them into memory",
        "BTDB", DiagnosticSeverity.Warning, isEnabledByDefault: true,
        helpLinkUri: "https://github.com/Bobris/BTDB/blob/master/Doc/Relations.md#modification-check-during-enumeration");
#pragma warning restore RS2008

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } = ImmutableArray.Create(Rule);

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(static start =>
        {
            if (start.Compilation.GetTypeByMetadataName("BTDB.ODBLayer.IRelation") == null) return;
            start.RegisterOperationAction(static c =>
            {
                if (c.Operation is IForEachLoopOperation loop) Analyze(c, loop);
            }, OperationKind.Loop);
        });
    }

    static void Analyze(OperationAnalysisContext context, IForEachLoopOperation loop)
    {
        if (loop.LoopControlVariable is not IVariableDeclaratorOperation { Symbol: var row } ||
            Unwrap(loop.Collection) is not IInvocationOperation { Arguments.Length: 1 } copy ||
            copy.TargetMethod is not { Name: "ToList" or "ToArray" } || !IsLinq(copy.TargetMethod, "Enumerable") ||
            Scan.Create(Unwrap(copy.Arguments[0].Value)) is not { } scan ||
            !new Body(scan, row).IsHarmless(loop.Body)) return;
        var name = (copy.Syntax as InvocationExpressionSyntax)?.Expression is MemberAccessExpressionSyntax access
            ? access.Name.GetLocation()
            : copy.Syntax.GetLocation();
        context.ReportDiagnostic(Diagnostic.Create(Rule, name, copy.TargetMethod.Name + "()"));
    }

    static IOperation Unwrap(IOperation operation)
    {
        while (operation is IConversionOperation { OperatorMethod: null } conversion) operation = conversion.Operand;
        return operation;
    }

    static bool IsLinq(IMethodSymbol method, string type) =>
        method.ContainingType?.Name == type && method.ContainingType.InNamespace("System", "Linq");

    static bool IsRelationBase(INamedTypeSymbol type) =>
        type.Name is "IRelation" or "ICovariantRelation" && type.InNamespace("BTDB", "ODBLayer");

    static bool IsRelation(ITypeSymbol? type) =>
        type is INamedTypeSymbol { TypeKind: TypeKind.Interface } named &&
        (IsRelationBase(named) || named.AllInterfaces.Any(IsRelationBase));

    /// The T of IRelation&lt;T&gt;, when the relation has exactly one.
    static INamedTypeSymbol? RowTypeOf(ITypeSymbol? relation)
    {
        if (relation is not INamedTypeSymbol named) return null;
        INamedTypeSymbol? result = null;
        foreach (var type in named.AllInterfaces.Add(named))
        {
            if (!IsRelationBase(type) || type.TypeArguments.Length != 1) continue;
            if (type.TypeArguments[0] is not INamedTypeSymbol rowType) return null;
            if (result != null && !SymbolEqualityComparer.Default.Equals(result, rowType)) return null;
            result = rowType;
        }

        return result;
    }

    static IEnumerable<IPropertySymbol> PropertiesOf(INamedTypeSymbol type)
    {
        for (INamedTypeSymbol? t = type; t != null; t = t.BaseType)
            foreach (var property in t.GetMembers().OfType<IPropertySymbol>())
                yield return property;
    }

    static IEnumerable<AttributeData> AttributesOf(IPropertySymbol property, string name) =>
        property.GetAttributes().Where(a => a.AttributeClass?.Name == name &&
                                            a.AttributeClass.InNamespace("BTDB", "ODBLayer"));

    static object? Argument(AttributeData attribute, int index, string name)
    {
        foreach (var named in attribute.NamedArguments)
            if (named.Key == name) return named.Value.Value;
        return index < attribute.ConstructorArguments.Length ? attribute.ConstructorArguments[index].Value : null;
    }

    /// The enumeration that was copied.
    sealed class Scan
    {
        internal IOperation Source = null!;
        internal INamedTypeSymbol RowType = null!;
        internal string[] PrimaryKey = null!;

        /// Arguments of FindById and ListById, which fix the leading primary key fields of the listed rows.
        internal ImmutableArray<IArgumentOperation> KeyPrefix = ImmutableArray<IArgumentOperation>.Empty;

        /// Fields whose change could move a row ahead of the enumeration, or make it another row.
        internal readonly HashSet<string> OrderedBy = [];

        /// One of them is computed from other properties, so changing any property could change it.
        internal bool OrderedByComputed;

        internal static Scan? Create(IOperation source)
        {
            var relation = source;
            IInvocationOperation? list = null;
            var query = false;
            while (relation is IInvocationOperation { TargetMethod: { Name: "Where" } where, Arguments.Length: 2 } call &&
                   IsLinq(where, "Queryable"))
            {
                relation = Unwrap(call.Arguments[0].Value);
                query = true;
            }

            if (relation is IInvocationOperation { Instance: { } instance } method && IsRelation(instance.Type) &&
                !IsRelation(method.Type))
            {
                if (method.TargetMethod.Name == "Query" && IsRelationBase(method.TargetMethod.ContainingType))
                    query = true;
                else if (query || !method.TargetMethod.IsAbstract || !IsListMethod(method.TargetMethod))
                    return null;
                else
                    list = method;
                relation = Unwrap(instance);
            }
            else if (query) return null;

            if (!IsRelation(relation.Type) || RowTypeOf(relation.Type) is not { } rowType) return null;
            var scan = new Scan { Source = source, RowType = rowType };
            return scan.ReadKeys(query, list) ? scan : null;
        }

        static bool IsListMethod(IMethodSymbol method) =>
            method.Name is { Length: > 6 } name &&
            (name.StartsWith("FindBy", System.StringComparison.Ordinal) ||
             name.StartsWith("ListBy", System.StringComparison.Ordinal)) &&
            method.ReturnType is INamedTypeSymbol
            {
                Name: "IEnumerable" or "ICollection" or "IReadOnlyCollection", TypeArguments.Length: 1
            };

        bool ReadKeys(bool query, IInvocationOperation? list)
        {
            var listedBy = list?.TargetMethod.Name.Substring(6);
            var byPrimaryKey = listedBy == null || listedBy.StartsWith("Id", System.StringComparison.Ordinal);
            var known = byPrimaryKey;
            var primaryKey = new List<(uint Order, string Name)>();
            foreach (var property in PropertiesOf(RowType))
            {
                foreach (var attribute in AttributesOf(property, "PrimaryKeyAttribute"))
                {
                    if (Argument(attribute, 1, "InKeyValue") is true) continue;
                    primaryKey.Add((Argument(attribute, 0, "Order") as uint? ?? 0, property.Name));
                    Add(property);
                }

                foreach (var attribute in AttributesOf(property, "SecondaryKeyAttribute"))
                {
                    // The method name may go on after the index name, and a query picks its index itself.
                    if (Argument(attribute, 0, "Name") is not string index) return false;
                    var used = listedBy?.StartsWith(index, System.StringComparison.Ordinal) ?? query;
                    if (!used) continue;
                    known = true;
                    Add(property);
                }
            }

            PrimaryKey = primaryKey.OrderBy(p => p.Order).Select(p => p.Name).ToArray();
            if (byPrimaryKey && list != null) KeyPrefix = list.Arguments;
            return known && PrimaryKey.Length > 0;
        }

        void Add(IPropertySymbol property)
        {
            OrderedBy.Add(property.Name);
            OrderedByComputed |= property.SetMethod == null;
        }
    }

    /// What the loop body does, as far as it can be seen.
    sealed class Body(Scan scan, ILocalSymbol row)
    {
        readonly HashSet<ISymbol> _assigned = new(SymbolEqualityComparer.Default);
        readonly List<IInvocationOperation> _removals = [];

        internal bool IsHarmless(IOperation body)
        {
            foreach (var operation in body.DescendantsAndSelf())
                if (!IsHarmlessOperation(operation)) return false;
            // Checked last, as an assignment may follow in the next pass of the loop.
            return _removals.All(RemovesCurrentRow) &&
                   !scan.Source.DescendantsAndSelf().Any(o => Referenced(o) is { } symbol && _assigned.Contains(symbol));
        }

        bool IsHarmlessOperation(IOperation operation)
        {
            switch (operation)
            {
                case IInvocationOperation invocation:
                    return IsHarmlessCall(invocation);
                case IAssignmentOperation assignment and not IDeconstructionAssignmentOperation:
                    return Assign(assignment.Target) &&
                           IsHarmlessOperator((assignment as ICompoundAssignmentOperation)?.OperatorMethod);
                case IIncrementOrDecrementOperation increment:
                    return Assign(increment.Target) && IsHarmlessOperator(increment.OperatorMethod);
                case IArgumentOperation { Parameter.RefKind: RefKind.Ref or RefKind.Out } argument:
                    return Assign(argument.Value);
                case IBinaryOperation binary:
                    return IsHarmlessOperator(binary.OperatorMethod);
                case IUnaryOperation unary:
                    return IsHarmlessOperator(unary.OperatorMethod);
                case IConversionOperation conversion:
                    return IsHarmlessOperator(conversion.OperatorMethod);
                case IObjectCreationOperation creation:
                    // Without an argument it gets neither the relation nor the row.
                    return creation.Arguments.Length == 0 || IsSystem(creation.Type);
                case IPropertyReferenceOperation { Arguments.Length: > 0 } indexer:
                    return IsSystem(indexer.Property.ContainingType);
                case IForEachLoopOperation nested:
                    return Unwrap(nested.Collection).Type is { } type &&
                           (type is IArrayTypeSymbol || IsSystem(type) || IsRelation(type));
                case IMethodReferenceOperation reference:
                    return IsHarmlessSystemMethod(reference.Method);
            }

            return operation.Kind is not (OperationKind.None or OperationKind.Invalid or OperationKind.Await
                or OperationKind.YieldReturn or OperationKind.Using or OperationKind.UsingDeclaration
                or OperationKind.DeconstructionAssignment or OperationKind.EventAssignment
                or OperationKind.RaiseEvent or OperationKind.DynamicInvocation
                or OperationKind.DynamicObjectCreation or OperationKind.DynamicMemberReference
                or OperationKind.DynamicIndexerAccess or OperationKind.FunctionPointerInvocation
                or OperationKind.TypeParameterObjectCreation);
        }

        bool Assign(IOperation target)
        {
            if (Referenced(target) is { } symbol) _assigned.Add(symbol);
            if (target is not IPropertyReferenceOperation property) return true;
            // An object initializer sets a new object, not a listed row.
            if (property.Instance is IInstanceReferenceOperation
                {
                    ReferenceKind: InstanceReferenceKind.ImplicitReceiver
                }) return true;
            // Any variable of the row's type may hold the current row.
            if (!MayBeRow(property.Property.ContainingType) && !MayBeRow(property.Instance?.Type)) return true;
            return !scan.OrderedByComputed && !scan.OrderedBy.Contains(property.Property.Name);
        }

        bool MayBeRow(ITypeSymbol? type) => AreRelated(type, scan.RowType) || AreRelated(type, row.Type);

        bool IsHarmlessCall(IInvocationOperation invocation)
        {
            var method = invocation.TargetMethod;
            if (invocation.Instance is { } instance && IsRelation(instance.Type))
            {
                if (IsRelationBase(method.ContainingType) && (method.Name is "Query" or "As")) return true;
                if (!method.IsAbstract) return false; // a default implementation may call anything
                if (IsReading(method.Name)) return true;
                if (RowTypeOf(instance.Type) is not { } rowType) return false;
                if (!AreRelated(rowType, scan.RowType)) return true;
                switch (method.Name)
                {
                    case "Update" or "ShallowUpdate":
                        return invocation.Arguments.Length == 1 && IsRow(invocation.Arguments[0].Value);
                    case "RemoveById" or "ShallowRemoveById":
                        _removals.Add(invocation);
                        return true;
                    default:
                        return false;
                }
            }

            // Obtaining a relation changes nothing; what is done with it is checked where it is done.
            if (IsRelation(method.ReturnType) &&
                (method.Name == "GetRelation" && method.ContainingType.InNamespace("BTDB", "ODBLayer") ||
                 method.Name == "Relation" && method.ContainingType is { Name: "Ambient" } ambient &&
                 ambient.InNamespace("BTDB", "Replication", "EventSourcing"))) return true;
            return IsHarmlessSystemMethod(method);
        }

        static bool IsReading(string name) =>
            name.StartsWith("FindBy", System.StringComparison.Ordinal) ||
            name.StartsWith("ListBy", System.StringComparison.Ordinal) ||
            name.StartsWith("CountBy", System.StringComparison.Ordinal) ||
            name.StartsWith("AnyBy", System.StringComparison.Ordinal) || name == "Contains";

        // Removing another row, or more of them, would drop rows which the copy still lists.
        bool RemovesCurrentRow(IInvocationOperation removal)
        {
            if (removal.Arguments.Length != scan.PrimaryKey.Length) return false;
            foreach (var argument in removal.Arguments)
            {
                if (argument.Parameter is not { } parameter) return false;
                var index = parameter.Ordinal;
                var value = Unwrap(argument.Value);
                if (value is IPropertyReferenceOperation { Instance: { } instance } property && IsRow(instance) &&
                    property.Property.Name == scan.PrimaryKey[index]) continue;
                // The same variable which selected the listed rows.
                var selected = scan.KeyPrefix.FirstOrDefault(a => a.Parameter?.Ordinal == index);
                if (selected == null || Referenced(value) is not (ILocalSymbol or IParameterSymbol) ||
                    !SymbolEqualityComparer.Default.Equals(Referenced(value), Referenced(Unwrap(selected.Value))) ||
                    _assigned.Contains(Referenced(value)!)) return false;
            }

            return true;
        }

        bool IsRow(IOperation operation) =>
            Unwrap(operation) is ILocalReferenceOperation local &&
            SymbolEqualityComparer.Default.Equals(local.Local, row);

        static ISymbol? Referenced(IOperation operation) => operation switch
        {
            ILocalReferenceOperation local => local.Local,
            IParameterReferenceOperation parameter => parameter.Parameter,
            IMemberReferenceOperation member => member.Member,
            _ => null
        };

        static bool IsHarmlessOperator(IMethodSymbol? method) => method == null || IsSystem(method.ContainingType);

        // A delegate or an interface may lead to code of the application, unless it is a collection.
        static bool IsHarmlessSystemMethod(IMethodSymbol method)
        {
            if (method.MethodKind == MethodKind.DelegateInvoke || method.ContainingType is not { } type) return false;
            if (type.TypeKind == TypeKind.Interface)
                return type.ContainingNamespace.ToDisplayString().StartsWith("System.Collections",
                           System.StringComparison.Ordinal) ||
                       type.Name is "IOrderedDictionary" or "IOrderedSet" && type.InNamespace("BTDB", "ODBLayer");
            return IsSystem(type);
        }

        static bool IsSystem(ITypeSymbol? type)
        {
            if (type?.ContainingNamespace is not { IsGlobalNamespace: false } ns) return false;
            while (!ns.ContainingNamespace.IsGlobalNamespace) ns = ns.ContainingNamespace;
            return ns.Name == "System";
        }

        static bool AreRelated(ITypeSymbol? a, ITypeSymbol? b) => IsOrDerives(a, b) || IsOrDerives(b, a);

        static bool IsOrDerives(ITypeSymbol? type, ITypeSymbol? from)
        {
            if (from == null || from.SpecialType == SpecialType.System_Object) return false;
            for (var t = type; t != null; t = t.BaseType)
                if (SymbolEqualityComparer.Default.Equals(t, from)) return true;
            return type != null && type.AllInterfaces.Contains(from, SymbolEqualityComparer.Default);
        }
    }
}
