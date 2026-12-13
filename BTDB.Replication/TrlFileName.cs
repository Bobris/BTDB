using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using BTDB.KVDBLayer;

namespace BTDB.Replication;

/// <summary>
/// A named canonical TRL identity, including a genesis or checkpoint recovery root. FileId must match
/// the key's {fileId}.trl filename; all terms share {fileId}.trl.
/// </summary>
public sealed record TrlSuccessor(string Key, uint FileId);

public static class TrlFileName
{
    public static string Key(uint fileId) => fileId != 0
        ? $"{fileId.ToString(CultureInfo.InvariantCulture)}.trl"
        : throw new ArgumentOutOfRangeException(nameof(fileId));

    internal static void Validate(TrlSuccessor next)
    {
        if (next.FileId != FileIdFromKey(next.Key)) throw new FormatException("TRL file ID does not match its key.");
    }

    /// <summary>TRL object names are an unpadded positive decimal native ID followed by .trl.
    /// Keys are relative to the database prefix, with no subdirectory.</summary>
    public static uint FileIdFromKey(string key)
    {
        ValidateKey(key);
        var name = key.AsSpan();
        if (!name.EndsWith(".trl", StringComparison.Ordinal) || name.Length <= 4 || name[0] == '0' ||
            !uint.TryParse(name[..^4], NumberStyles.None, CultureInfo.InvariantCulture, out var id))
            throw new FormatException("TRL keys must end in {fileId}.trl with an unpadded positive decimal ID.");
        return id;
    }

    internal static void ValidateKey(string key)
    {
        if (string.IsNullOrEmpty(key) || key.Length > 256 ||
            key.StartsWith('/') || key.Contains("..", StringComparison.Ordinal))
            throw new FormatException("Invalid object key.");
        foreach (var c in key)
            if (!(char.IsAsciiLetterOrDigit(c) || c is '/' or '-' or '_' or '.'))
                throw new FormatException("Object keys must use the restricted ASCII object namespace.");
    }

    // Native files use a nonzero decimal ID and .trl, .pvl or .kvi.
    internal static bool TryParseNativeFileName(string name, out uint id, out KVFileType type)
    {
        var dot = name.LastIndexOf('.');
        type = dot <= 0 ? KVFileType.Unknown : name[dot..] switch
        {
            ".pvl" => KVFileType.PureValues, ".kvi" => KVFileType.KeyIndex, ".trl" => KVFileType.TransactionLog,
            _ => KVFileType.Unknown
        };
        id = 0;
        return type != KVFileType.Unknown &&
               uint.TryParse(name.AsSpan(0, dot), NumberStyles.None, CultureInfo.InvariantCulture, out id) && id != 0;
    }

    // Native KVI references define its closure. Protect retained TRLs from old deletion marks before publication.
    internal static async ValueTask ProtectKeyIndexTrlsAsync(IReplicationStorage storage, KeyIndexSnapshot snapshot,
        CancellationToken cancellation)
    {
        var first = snapshot.TransactionLogFileId;
        var required = new HashSet<uint> { snapshot.TransactionLogFileId };
        foreach (var source in snapshot.Sources)
        {
            if (source.FileType != KVFileType.TransactionLog) continue;
            required.Add(source.FileId);
            if (source.FileId < first) first = source.FileId;
        }
        await foreach (var file in storage.EnumerateMaintenanceAsync(cancellation).ConfigureAwait(false))
        {
            if (file.FileType != KVFileType.TransactionLog) continue;
            required.Remove(file.FileId);
            if (file.FileId >= first && file.DeleteAfter != null)
                await storage.CancelDeletionAsync(file, cancellation).ConfigureAwait(false);
        }
        if (required.Count != 0) throw new FileNotFoundException("A required checkpoint TRL is missing.");
    }
}
