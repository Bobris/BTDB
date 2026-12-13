using Microsoft.Extensions.DependencyInjection;

namespace BTDB.Replication.Node.Test;

/// <summary>The database's canonical files and the EventLog's objects as storage holds them.</summary>
public class StorageReportTest
{
    [Fact]
    public async Task TheReportListsTheDatabaseFilesAndTheEventLogObjectsWithTheirSizes()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        await node.AddNoteAsync("stored");
        var blobs = node.Services.GetRequiredService<INodeBlobStore>();
        var blobPayload = "stored blob bytes"u8.ToArray();
        await blobs.PutAsync(blobPayload);
        var reports = node.Services.GetRequiredService<NodeStorageReport>();

        var report = await TestNode.EventuallyAsync(async () =>
        {
            var current = await reports.ReadAsync(CancellationToken.None);
            return current.Database.Files.Any(file => file.Type == "trl" && file.Length > 0) &&
                   current.EventLog.Objects.Any(one => one.Topic == BTDBNode.DataTopic) ? current : null;
        }, "the published TRL and the data topic's objects");

        Assert.Equal(NodeStorage.LocalDirectoryKind, report.Kind);
        Assert.Equal(Path.Combine(root.Path, "data", "shared"), report.Location);
        Assert.Equal(BTDBNodeHosting.SingleNode, report.Node);
        Assert.Null(report.Database.Error);
        Assert.Equal("db/main/", report.Database.Prefix);
        var trl = report.Database.Files.First(file => file.Type == "trl");
        Assert.Equal($"{trl.FileId}.trl", trl.Key);
        Assert.False(trl.Sealed); // the only TRL yet is still written
        Assert.Null(report.EventLog.Error);
        Assert.Equal("events/data.layer2", report.EventLog.MetadataKey);
        Assert.True(report.EventLog.MetadataLength > 0);
        var split = report.EventLog.Objects.First(one => one.Topic == BTDBNode.DataTopic);
        Assert.Equal(0, split.Level);
        Assert.Equal($"data/{split.Number:D20}.elog", split.Key);
        Assert.True(split.Length > 0);
        Assert.NotNull(report.Blobs);
        Assert.Null(report.Blobs.Error);
        Assert.Equal(NodeStorage.BlobsPrefix, report.Blobs.Prefix);
        Assert.Equal(1, report.Blobs.Count);
        Assert.Equal(blobPayload.Length, report.Blobs.TotalLength);
        Assert.NotNull(report.Leader);
        Assert.Null(report.Leader.Error);
        Assert.True(report.Leader.Term >= 1);
        Assert.Equal(TestDomain.Generation, report.Leader.ApplicationGeneration);
        Assert.Equal(BTDBNodeHosting.SingleNode, report.Leader.NodeId);
        Assert.False((await reports.ReadVersionsAsync(CancellationToken.None)).Supported);
    }

    [Fact]
    public async Task VersionsAreCountedPerPrefixApartFromCurrentAndDeletedBlobs()
    {
        static async IAsyncEnumerable<StoredBlobVersion> Blobs()
        {
            yield return new("db/main/1.trl", 100, true, false);
            yield return new("db/main/1.trl", 90, false, false);
            yield return new("db/main/1.trl", 80, false, false);
            yield return new("db/main/4.kvi", 10, false, true);
            yield return new("eventlog/data/00000000000000000001.elog", 7, true, false);
            yield return new("cluster/leader.json", 1, true, false);
            await Task.CompletedTask;
        }
        var versions = await NodeStorageReport.CountVersionsAsync(Blobs());
        Assert.True(versions.Supported);
        Assert.Equal(
        [
            new StorageVersionGroupDto("cluster/", 1, 1, 0, 0, 0, 0),
            new StorageVersionGroupDto("db/main/*.kvi", 0, 0, 0, 0, 1, 10),
            new StorageVersionGroupDto("db/main/*.trl", 1, 100, 2, 170, 0, 0),
            new StorageVersionGroupDto("eventlog/data/", 1, 7, 0, 0, 0, 0),
        ], versions.Groups);
    }

    [Fact]
    public async Task AFailedListingIsReportedInsteadOfThrown()
    {
        static async IAsyncEnumerable<StoredBlobVersion> Failing()
        {
            yield return new("db/main/1.trl", 100, true, false);
            await Task.CompletedTask;
            throw new IOException("Listing failed.");
        }
        var versions = await NodeStorageReport.CountVersionsAsync(Failing());
        Assert.Equal("Listing failed.", versions.Error);
        Assert.Empty(versions.Groups);
    }

    [Theory]
    [InlineData("data/00000000000000000007.elog", "data", 0, 7ul)]
    [InlineData("data/l2/00000000000000001000.elog", "data", 2, 1000ul)]
    [InlineData("data/l0/00000000000000001000.elog", "data", -1, 0ul)]
    [InlineData("data/7.elog", "data", -1, 0ul)]
    [InlineData("loose.bin", "", -1, 0ul)]
    public void EventLogKeysAreReadAsSplitsOrMergedObjects(string key, string topic, int level, ulong number) =>
        Assert.Equal((topic, level, number), NodeStorageReport.ParseKey(key));
}
