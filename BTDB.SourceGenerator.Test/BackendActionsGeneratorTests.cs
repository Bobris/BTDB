using System.Threading.Tasks;
using Xunit;

namespace BTDB.SourceGenerator.Tests;

public class BackendActionsGeneratorTests : GeneratorTestsBase
{
    [Fact]
    public Task VerifyPartialHandlersWithInterfacesOnLaterDeclarationsAreRegisteredOnce()
    {
        return VerifySourceGenerator("""
            using System;
            using System.Threading.Tasks;
            using BTDB.BackendActions;

            namespace TestNamespace;

            public class Result;
            public class Job : ActionInput<Result>;

            public partial class JobHandler;

            public partial class JobHandler : IActionHandler<Job, Result>
            {
                public Task<ActionResult<Result>> ExecuteAsync(Job input, IActionContext context) =>
                    Task.FromResult<ActionResult<Result>>(new Result());
                public void OnFinished(Job input, ActionOutcome<Result> outcome) { }
            }

            public partial class JobHandler : IDisposable
            {
                public void Dispose() { }
            }
            """);
    }

    [Fact]
    public Task VerifyHandlersAreRegisteredWithTheirInputsMetadata()
    {
        return VerifySourceGenerator("""
            using System;
            using System.Threading.Tasks;
            using BTDB;
            using BTDB.BackendActions;

            namespace TestNamespace;

            [Generate]
            public class Result
            {
                public string Text { get; set; } = "";
            }

            [BackendAction(Name = "reports", Cpu = 40, MaxConcurrent = 3, ConcurrencyGroup = "heavy", SingleRunningPerTenant = true,
                Priority = ActionPriority.Low)]
            [MonthlyScheduled(31, 90)]
            public class Report : ActionInput<Result>
            {
                public int Pages { get; set; }
            }

            public class Mail : ActionInput<Result>
            {
                public Mail(string to) => To = to;
                public string To { get; set; }
            }

            public class ReportHandler : IActionHandler<Report, Result>
            {
                public Task<ActionResult<Result>> ExecuteAsync(Report input, IActionContext context) => Task.FromResult<ActionResult<Result>>(new Result());
                public void OnFinished(Report input, ActionOutcome<Result> outcome) { }
            }

            // Two inputs, and no parameterless constructor: RegisterGenerated needs a handler factory.
            internal sealed class MailHandler(string server) : IActionHandler<Mail, Result>, IActionHandler<Report, Result>
            {
                public Task<ActionResult<Result>> ExecuteAsync(Mail input, IActionContext context) => Task.FromResult<ActionResult<Result>>(new Result { Text = server });
                public void OnFinished(Mail input, ActionOutcome<Result> outcome) { }
                public Task<ActionResult<Result>> ExecuteAsync(Report input, IActionContext context) => Task.FromResult<ActionResult<Result>>(new Result());
                public void OnFinished(Report input, ActionOutcome<Result> outcome) { }
            }
            """);
    }

    [Fact]
    public Task VerifyAbstractGenericPrivateAndInheritedHandlersAreSkipped()
    {
        return VerifySourceGenerator("""
            using System.Threading.Tasks;
            using BTDB.BackendActions;

            namespace TestNamespace;

            public class Result
            {
            }

            public class Job : ActionInput<Result>
            {
            }

            public abstract class HandlerBase<TInput> : IActionHandler<TInput, Result> where TInput : ActionInput<Result>
            {
                public Task<ActionResult<Result>> ExecuteAsync(TInput input, IActionContext context) => Task.FromResult<ActionResult<Result>>(new Result());
                public void OnFinished(TInput input, ActionOutcome<Result> outcome) { }
            }

            // Registered: the interface comes from a generic base.
            public class JobHandler : HandlerBase<Job>
            {
            }

            // Not registered: its concrete base registers the same input.
            public class DerivedJobHandler : JobHandler
            {
            }

            public class GenericHandler<TInput> : HandlerBase<TInput> where TInput : ActionInput<Result>
            {
            }

            public class Outer
            {
                class PrivateHandler : HandlerBase<Job>
                {
                }
            }
            """);
    }

    [Fact]
    public Task VerifyConsumeOnlyActionHandlersAreRegistered()
    {
        return VerifySourceGenerator("""
            using BTDB.BackendActions;

            namespace TestNamespace;

            [BackendAction(Name = "expire")]
            [DailyScheduled(30)]
            public class Expire : ActionInput
            {
                public ulong Id { get; set; }
            }

            public sealed class ExpireHandler : IConsumeActionHandler<Expire>
            {
                public void Consume(Expire input) { }
            }
            """);
    }

    [Fact]
    public Task VerifyNoResultActionHandlersAreRegistered()
    {
        return VerifySourceGenerator("""
            using System.Threading.Tasks;
            using BTDB.BackendActions;

            namespace TestNamespace;

            [BackendAction(Name = "sync", MaxConcurrent = 1)]
            [RepeatedlyScheduled(5)]
            public class SyncGroups : ActionInput
            {
                public ulong GroupId { get; set; }
            }

            public sealed class SyncGroupsHandler : IActionHandler<SyncGroups>
            {
                public Task ExecuteAsync(SyncGroups input, IActionContext context) => Task.CompletedTask;
            }
            """);
    }

    [Fact]
    public Task VerifyManualActionHandlerSkippedAndActivatorUtilitiesConstructorSelected()
    {
        return VerifySourceGenerator("""
            using System.Threading.Tasks;
            using BTDB.BackendActions;
            using Microsoft.Extensions.DependencyInjection;

            namespace Microsoft.Extensions.DependencyInjection
            {
                [System.AttributeUsage(System.AttributeTargets.Constructor)]
                public sealed class ActivatorUtilitiesConstructorAttribute : System.Attribute;
            }

            namespace TestNamespace
            {
                public class Dep;

                public class SkippedJob : ActionInput;

                [ManualActionHandler]
                public sealed class SkippedJobHandler : IActionHandler<SkippedJob>
                {
                    public Task ExecuteAsync(SkippedJob input, IActionContext context) => Task.CompletedTask;
                }

                public class MultiCtorJob : ActionInput;

                public sealed class MultiCtorJobHandler : IActionHandler<MultiCtorJob>
                {
                    public MultiCtorJobHandler() { }

                    [ActivatorUtilitiesConstructor]
                    public MultiCtorJobHandler(Dep dep) { _ = dep; }

                    public Task ExecuteAsync(MultiCtorJob input, IActionContext context) => Task.CompletedTask;
                }
            }
            """);
    }
}
