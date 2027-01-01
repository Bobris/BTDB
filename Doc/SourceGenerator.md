# Features of the Source Generator

## IOC Container

BTDB IOC can also be exposed through `Microsoft.Extensions.DependencyInjection`.
The supported modes are standalone BTDB IOC, BTDB IOC with fallback into `ContainerBuilder.ServiceCollection`, and
full bidirectional integration via `UseBtdbIoc(...)`.
In ASP.NET Core Minimal API, call `builder.Services.UseBtdbIoc(containerBuilder)` and BTDB registrations become
available as normal DI services, including endpoint parameters.
When code needs the BTDB root container from the ASP.NET root `IServiceProvider`, resolve `IRootContainer`; scoped
code should keep using `IContainer`.

```csharp
using BTDB.IOC;

var builder = WebApplication.CreateBuilder(args);

var containerBuilder = new ContainerBuilder();
containerBuilder.RegisterType<MyService>().As<IMyService>().SingleInstance();

builder.Services.UseBtdbIoc(containerBuilder);

var app = builder.Build();

app.MapGet("/hello", (IMyService service) => service.Hello());

app.Run();
```

### Classes

BTDB IOC Container needs Factories for all types that should be constructable.
Mark type or any of its base classes or interfaces by `[Generate]` attribute.
Constructor with most parameters will be used for construction. It may be private, the generated factory calls it
through `UnsafeAccessor`, so the type does not need to be partial.
Type must be public or internal.

```csharp
[Generate]
public class MyService
{
    public MyService(int a, string b)
    {
    }
}
```

```csharp
[Generate]
public interface IMyService
{
}

public class MyService : IMyService
{
    public MyService(int a, string b)
    {
    }
}
```

You can customize resolved parameter name by `[Dependency("name")]` attribute or by
Microsoft.Extensions.DependencyInjection.FromKeyedServices attribute.

```csharp
[Generate]
public class MyService
{
    public MyService([Dependency("key1")] int a, [Microsoft.Extensions.DependencyInjection.FromKeyedServices("key2")] string b)
    {
    }
}
```

All injectable properties or fields must be marked by `[Dependency]` attribute.

```csharp
internal class MyService : IMyService
{
    [Dependency]
    internal ILogger Logger { get; init; }
    [Dependency]
    internal ILooger Logger2;
}
```

If property name is different from named registration You can define named resolve of property by
using `[Dependency("name")]` attribute.

`[Dependency]` members declared in base classes are injected too, including private ones. A member overridden in a
derived class is injected once. A base `[Dependency]` member that a derived member of the same name hides (with `new`,
or as a private member of the same name) would not be injected, so the generator reports error BTDB0058. The generator does not see private members of other assemblies: a
property whose setter is private there is set through reflection, and a private field there is not injected.

### Delegates and Func<...>

If you want to make resolvable some delegate mark its declaration by `[Generate]` attribute.

```csharp
[Generate]
public delegate IMyService Factory(int a);
```

If you want to make Func<...> resolvable just declare new delegate with same signature and mark it by `[Generate]`
attribute.
It means that previous example also allows to use `Func<int, IMyService>`.

### How to generate for specific generic type instance

```csharp
[GenerateFor(typeof(MyService<int>))]
internal class MyService<T> : IMyService
{
}
```

### How to generate for class not under your control

```csharp
[assembly: GenerateFor(typeof(ForeignType))]
```

### How to use constructor with not most parameters

```csharp
[GenerateFor(typeof(MyService), ConstructorParameters = [typeof(int)])]
internal class MyService : IMyService
{
    internal MyService(int a)
    {
    }

    internal MyService(int a, string b)
    {
    }
}
```

Note: using this attribute has higher priority over [Generate] attribute on type or its ancestors. It is not checked,
but type of service should be identical.

`ConstructorParameters` must list the exact parameter types of a usable constructor; when no constructor matches, the
generator reports error BTDB0055.

Of course type itself does not need to by under your control. So you can use it on assembly level too.

```csharp
[assembly: GenerateFor(typeof(MyService), ConstructorParameters = [typeof(int)])]
```

### Additional automatically resolved types

```csharp
Func<T>
Func<P1,T> // where P1 must be reference type
Func<IContainer,T>
Tuple<T1>
Tuple<T1,T2>
Tuple<T1,T2,T3>
IEnumerable<T>
Lazy<T>
T[]

```

## Relation query interceptors

`IRelation.Query<T>()` queries written as one chain, with their lambdas inline, are intercepted when the project opts
in to the generator's interceptors:

```xml
<PropertyGroup>
    <InterceptorsNamespaces>$(InterceptorsNamespaces);BTDB.Interceptors</InterceptorsNamespaces>
</PropertyGroup>
```

```csharp
// Intercepted: Where and FirstOrDefault run without building their expressions.
var person = table.Query<Person>().Where(p => p.TenantId == tenant && p.Id == id).FirstOrDefault();

// Not intercepted, but still correct: the query is in a variable, or the predicate is passed in.
var query = table.Query<Person>();
var count = query.Count(predicate);
```

Intercepted operators are `Where`, `Select`, `OrderBy`, `OrderByDescending`, `ThenBy`, `ThenByDescending`, `Skip`,
`Take`, `Count`, `LongCount`, `Any`, `All`, `First`, `FirstOrDefault`, `Single`, `SingleOrDefault`, `Last`,
`LastOrDefault`, `Min`, `Max`, `Sum` and `Average`, without comparers or element indexes. The generator emits one
interceptor per call site into a file-local class in namespace `BTDB.Interceptors`. Each first asks BTDB to handle the
call and otherwise calls the original `Queryable` method, so a source that is not a relation query behaves as before.

At run time, intercepted operators build a chain of links instead of expressions. The first execution of a call site
builds the full expression once and records where its captured values are; later executions read the values directly
and reuse the cached plan. Queries passed to code which reads `Expression` still get the full expression.

Interceptors need the `InterceptsLocation` support of the .NET 9 SDK compiler (Roslyn 4.12) or newer; with an older
compiler, or without the opt-in, nothing is generated.

## Warning of a useless copy of relation rows

The package contains an analyzer which reports the warning BTDB0060 for a loop such as:

```csharp
foreach (var show in shows.ToList()) // BTDB0060: 'ToList()' is not needed
{
    show.Capacity = Math.Max(show.SeatsLeft, 100);
    shows.Update(show);
}
```

Rows can be updated or removed while they are enumerated, and the copy loads all of them into memory; see
[Relations](Relations.md#modification-check-during-enumeration). It looks at `ToList()` and `ToArray()` of the relation,
of `FindBy…` and `ListBy…` methods returning more rows, and of `Query<T>()` with or without `Where`, directly in `foreach`.

It reports only what it can see to be safe, so it misses some useless copies. It keeps quiet when the loop:

- inserts or upserts into the same relation, or calls anything of it but a read, `Update` of the current row or
  `RemoveById` of the current row's primary key,
- changes a primary key field, or a field of the secondary index it lists by (for `Query`, of any secondary index),
- calls a method, delegate or constructor with arguments which is not from .NET, as it could reach the relation,
- contains `await` or `yield return`.

Change its severity like that of any analyzer, for example with `dotnet_diagnostic.BTDB0060.severity = none` in
`.editorconfig`, or silence one loop with `#pragma warning disable BTDB0060`. There is no automatic fix.

## Backend action handlers

In a project referencing `BTDB.BackendActions`, every concrete, non-generic public or internal class implementing
`IActionHandler<TInput, TResult>` gets a module initializer that adds it to `GeneratedActions`, with its input's
`[BackendAction]` and schedule values, a factory of the input for scheduled starts and, when the handler has an
accessible parameterless constructor, a factory of the handler. `BackendActions.RegisterGenerated` registers them
without reflection; see [backend actions](BackendActions.md#register-and-host).
