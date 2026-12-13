using System;
using System.Globalization;
using System.IO;
using System.Text;
using BTDB.ODBLayer;
using Force.Crc32;

namespace ODbDump.Visitor
{
    enum HashType
    {
        None,
        Crc32
    }

    class ToFilesVisitorForComparison : ToConsoleVisitorForComparison, IDisposable
    {
        readonly Crc32Algorithm? _hashAlgorithm;
        protected StreamWriter? Output;
        readonly string _fileSuffix;

        public ToFilesVisitorForComparison(HashType hashType)
        {
            switch (hashType)
            {
                case HashType.None:
                    _fileSuffix = ".txt";
                    break;
                case HashType.Crc32:
                    (_hashAlgorithm, _fileSuffix) = (new Crc32Algorithm(), "-CRC32.txt");
                    break;
                default:
                    throw new NotSupportedException();
            }
        }

        StreamWriter OpenOutputStream(string filename) =>
            new StreamWriter(File.Open(filename, FileMode.Create, FileAccess.Write));

        string ToValidFilename(string filename) =>
            string.Join("_", filename.Split(Path.GetInvalidFileNameChars())) + _fileSuffix;

        public override void Print(string s)
        {
            Output!.WriteLine(new string(' ', _indent * 2) + s);
        }

        public override bool NeedScalarAsText()
        {
            return false;
        }

        public override bool NeedScalarAsObject()
        {
            return true;
        }

        public override void ScalarAsObject(object? content)
        {
            if (_hashAlgorithm != null && content is string str)
            {
                var hash = _hashAlgorithm.ComputeHash(Encoding.UTF8.GetBytes(str));
                ScalarAsText(Convert.ToHexString(hash));
            }
            else
            {
                ScalarAsText(string.Format(CultureInfo.InvariantCulture, "{0}", content));
            }
        }

        public override bool VisitSingleton(uint tableId, string? tableName, ulong oid)
        {
            Output?.Dispose();
            Output = OpenOutputStream($"{ToValidFilename(tableName ?? $"Unknown_{tableId}_{oid}")}.txt");

            return base.VisitSingleton(tableId, tableName, oid);
        }

        public override bool StartRelation(ODBIteratorRelationInfo relationInfo)
        {
            Output?.Dispose();
            Output = OpenOutputStream($"{ToValidFilename(relationInfo.Name)}.txt");

            return base.StartRelation(relationInfo);
        }

        public override void EndRelation()
        {
            Output?.Dispose();

            base.EndRelation();
        }

        public void Dispose()
        {
            _hashAlgorithm?.Dispose();
            Output?.Dispose();
        }
    }
}