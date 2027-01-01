using System.Collections.Immutable;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Xunit;

namespace BTDB.SourceGenerator.Tests;

public class UselessRelationCopyAnalyzerTests : GeneratorTestsBase
{
    static string Source(string statements) => $$"""
        using System;
        using System.Collections.Generic;
        using System.Linq;
        using System.Threading.Tasks;
        using BTDB.ODBLayer;

        public class Show
        {
            [PrimaryKey(1)] public ulong TenantId { get; set; }
            [PrimaryKey(2)] public ulong Id { get; set; }
            [InKeyValue(3)] public int Rank { get; set; }
            [SecondaryKey("Date")] public DateTime Date { get; set; }
            public string Name { get; set; } = "";
            [SecondaryKey("LowerName")] public string LowerName => Name.ToLowerInvariant();
            public int Seats { get; set; }
            public int Capacity { get; set; }
            public IDictionary<int, string> Notes { get; set; } = null!;
        }

        public class ShowSeats
        {
            public ulong Id { get; set; }
            public int Seats { get; set; }
        }

        public interface IShows : IRelation<Show>
        {
            void Insert(Show show);
            void Update(Show show);
            void ShallowUpdate(Show show);
            bool UpdateByIdSeats(ulong tenantId, ulong id, int seats);
            bool RemoveById(ulong tenantId, ulong id);
            int RemoveById(ulong tenantId);
            Show? FindByIdOrDefault(ulong tenantId, ulong id);
            IEnumerable<Show> FindById(ulong tenantId);
            IEnumerable<ShowSeats> FindByIdSeats(ulong tenantId);
            IEnumerable<Show> ListById(ulong tenantId, AdvancedEnumeratorParam<ulong> id);
            IEnumerable<Show> ListByDate(AdvancedEnumeratorParam<DateTime> date);
            IEnumerable<Show> ListByLowerName(AdvancedEnumeratorParam<string> name);
            void Helper(Show show) => Insert(show);
        }

        public class LogEntry
        {
            [PrimaryKey(1)] public ulong Id { get; set; }
            public string Text { get; set; } = "";
        }

        public interface ILog : IRelation<LogEntry>
        {
            void Insert(LogEntry entry);
        }

        public class Test
        {
            static void Anything(object? o = null) { }
            static Show Copy(Show show) => show;

            public void Run(IObjectDBTransaction tr, IShows shows, ILog log, ulong tenantId, ulong otherId,
                List<Show> list, Action action, AdvancedEnumeratorParam<ulong> ids, AdvancedEnumeratorParam<DateTime> dates,
                AdvancedEnumeratorParam<string> names, IProgress<int> progress)
            {
                var count = 0;
                {{statements}}
            }
        }
        """;

    static async Task<Diagnostic[]> AnalyzeAsync(string source, bool includeBtdbReference = true)
    {
        var compilation = CreateCompilation(source, includeBtdbReference);
        Assert.Empty(compilation.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
        var diagnostics = await compilation.WithAnalyzers([new UselessRelationCopyAnalyzer()]).GetAllDiagnosticsAsync();
        Assert.DoesNotContain(diagnostics, d => d.Id == "AD0001"); // an exception in the analyzer
        return diagnostics.Where(d => d.Id == UselessRelationCopyAnalyzer.DiagnosticId).ToArray();
    }

    [Theory]
    // The upgrade which fills a new field.
    [InlineData("foreach (var s in tr.GetRelation<IShows>().ToList()) { s.Capacity = Math.Max(s.Seats, 100); shows.Update(s); }")]
    // What may be listed.
    [InlineData("foreach (var s in shows.ToList()) { }")]
    [InlineData("foreach (var s in shows.ToArray()) { }")]
    [InlineData("foreach (Show s in Enumerable.ToList(shows)) { }")]
    [InlineData("foreach (var s in shows.FindById(tenantId).ToList()) { }")]
    [InlineData("foreach (var s in shows.FindByIdSeats(tenantId).ToList()) count += s.Seats;")]
    [InlineData("foreach (var s in shows.ListById(tenantId, ids).ToList()) { }")]
    [InlineData("foreach (var s in shows.ListByDate(dates).ToList()) { }")]
    [InlineData("foreach (var s in shows.Query<Show>().ToList()) { }")]
    [InlineData("foreach (var s in shows.Query<Show>().Where(s => s.Seats > 5).Where(s => s.Id > 1).ToArray()) { }")]
    // What the body may do.
    [InlineData("foreach (var s in shows.ToList()) { s.Date = s.Date.AddDays(1); s.Rank++; s.Name += \"x\"; shows.Update(s); }")]
    [InlineData("foreach (var s in shows.ListByDate(dates).ToList()) { s.Seats = 1; shows.ShallowUpdate(s); }")]
    [InlineData("foreach (var s in shows.ListByLowerName(names).ToList()) shows.RemoveById(s.TenantId, s.Id);")]
    [InlineData("foreach (var s in shows.ToList()) if (s.Seats == 0) shows.RemoveById(s.TenantId, s.Id); else break;")]
    [InlineData("foreach (var s in shows.FindById(tenantId).ToList()) shows.RemoveById(tenantId, s.Id);")]
    [InlineData("foreach (var s in shows.ToList()) { log.Insert(new LogEntry { Id = s.Id, Text = $\"{s.Name}\" }); }")]
    [InlineData("foreach (var s in shows.ToList()) { var other = shows.FindByIdOrDefault(s.TenantId, otherId); count += shows.Count; }")]
    [InlineData("foreach (var s in shows.ToList()) { s.Notes[1] = \"a\"; s.Notes.Add(2, \"b\"); list.Add(s); shows.Update(s); }")]
    [InlineData("foreach (var s in shows.ToList()) foreach (var l in log) Console.WriteLine(s.Name + l.Text);")]
    [InlineData("foreach (var s in shows.ToList()) count += list.Where(x => x.Id == s.Id).Sum(x => x.Seats);")]
    public async Task ReportsACopyTheLoopDoesNotNeed(string statements)
    {
        var diagnostic = Assert.Single(await AnalyzeAsync(Source(statements)));
        Assert.Equal(DiagnosticSeverity.Warning, diagnostic.Severity);
        var called = statements.Contains("ToArray") ? "ToArray" : "ToList";
        Assert.Contains($"'{called}()' is not needed", diagnostic.GetMessage());
        Assert.Contains(called, diagnostic.Location.SourceTree!.ToString().Substring(
            diagnostic.Location.SourceSpan.Start, diagnostic.Location.SourceSpan.Length));
    }

    [Theory]
    // New rows could be listed.
    [InlineData("foreach (var s in shows.ToList()) shows.Insert(new Show { TenantId = s.TenantId, Id = s.Id + 1000 });")]
    [InlineData("foreach (var s in shows.ToList()) shows.Upsert(s);")]
    [InlineData("foreach (var s in shows.ToList()) tr.GetRelation<IShows>().Insert(new Show());")]
    [InlineData("foreach (var s in shows.ToList()) { IRelation<Show> same = shows; same.Upsert(s); }")]
    // The row moves in the listed index, or becomes another one.
    [InlineData("foreach (var s in shows.ListByDate(dates).ToList()) { s.Date = s.Date.AddDays(1); shows.Update(s); }")]
    [InlineData("foreach (var s in shows.ListByLowerName(names).ToList()) { s.Name = \"z\"; shows.Update(s); }")]
    [InlineData("foreach (var s in shows.Query<Show>().Where(s => s.Seats > 5).ToList()) { s.Date = s.Date.AddDays(1); shows.Update(s); }")]
    [InlineData("foreach (var s in shows.ToList()) { s.Id++; shows.Update(s); }")]
    [InlineData("foreach (var s in shows.ListByDate(dates).ToList()) { var same = s; same.Date = default; shows.Update(s); }")]
    // Other rows change, which the copy lists as they were.
    [InlineData("foreach (var s in shows.ToList()) shows.RemoveById(s.TenantId, otherId);")]
    [InlineData("foreach (var s in shows.ToList()) shows.RemoveById(s.Id, s.TenantId);")]
    [InlineData("foreach (var s in shows.ToList()) shows.RemoveById(s.TenantId);")]
    [InlineData("foreach (var s in shows.ToList()) shows.RemoveById(tenantId, s.Id);")]
    [InlineData("foreach (var s in shows.FindById(tenantId).ToList()) { shows.RemoveById(tenantId, s.Id); tenantId++; }")]
    [InlineData("foreach (var s in shows.ToList()) shows.RemoveAll();")]
    [InlineData("foreach (var s in shows.ToList()) { var o = shows.FindByIdOrDefault(1, otherId)!; o.Seats++; shows.Update(o); }")]
    [InlineData("foreach (var s in shows.ToList()) shows.UpdateByIdSeats(s.TenantId, s.Id, 1);")]
    // Code which is not seen.
    [InlineData("foreach (var s in shows.ToList()) Anything(shows);")]
    [InlineData("foreach (var s in shows.ToList()) Anything();")]
    [InlineData("foreach (var s in shows.ToList()) shows.Update(Copy(s));")]
    [InlineData("foreach (var s in shows.ToList()) shows.Helper(s);")]
    [InlineData("foreach (var s in shows.ToList()) action();")]
    [InlineData("foreach (var s in shows.ToList()) progress.Report(s.Seats);")]
    [InlineData("foreach (var s in shows.ToList()) list.ForEach(Anything);")]
    [InlineData("foreach (var s in shows.ToList()) { dynamic d = s; d.Update(); }")]
    [InlineData("foreach (var s in shows.ToList()) { void Local() => shows.Insert(s); Local(); }")]
    [InlineData("foreach (var s in shows.ToList()) tr.Commit();")]
    [InlineData("foreach (var s in shows.ToList()) { shows = null!; }")]
    // The list itself is used, or it is not such a loop.
    [InlineData("var all = shows.ToList(); foreach (var s in all) { } count = all.Count;")]
    [InlineData("count = shows.ToList().Count;")]
    [InlineData("foreach (var s in shows) { }")]
    [InlineData("foreach (var s in list.ToList()) { }")]
    // These do not list the rows one by one from the relation.
    [InlineData("foreach (var s in shows.Query<Show>().OrderBy(s => s.Seats).ToList()) { }")]
    [InlineData("foreach (var s in shows.OrderBy(s => s.Seats).ToList()) { }")]
    [InlineData("foreach (var id in shows.Query<Show>().Select(s => s.Id).ToList()) { }")]
    public async Task KeepsQuietWhenTheCopyMayBeNeeded(string statements) =>
        Assert.Empty(await AnalyzeAsync(Source(statements)));

    [Fact]
    public async Task KeepsQuietInIteratorsAndAsyncLoops() =>
        Assert.Empty(await AnalyzeAsync(Source("") + """

            public class Other
            {
                public IEnumerable<Show> Each(IShows shows)
                {
                    foreach (var s in shows.ToList()) yield return s;
                }

                public async Task Wait(IShows shows)
                {
                    foreach (var s in shows.ToList()) await Task.Delay(1);
                }
            }
            """));

    [Fact]
    public async Task APragmaSilencesIt()
    {
        var source = Source("""
            #pragma warning disable BTDB0060
                            foreach (var s in shows.ToList()) { }
            #pragma warning restore BTDB0060
            """);
        Assert.Empty((await AnalyzeAsync(source)).Where(d => !d.IsSuppressed));
    }

    [Fact]
    public async Task DoesNothingWithoutBtdb() =>
        Assert.Empty(await AnalyzeAsync("""
            using System.Collections.Generic;
            using System.Linq;
            public class Test { public void Run(List<int> list) { foreach (var i in list.ToList()) { } } }
            """, includeBtdbReference: false));
}
