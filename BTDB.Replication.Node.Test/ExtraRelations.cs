using BTDB.ODBLayer;

namespace BTDB.Replication.Node.Test.Sub
{
    public class SubNote
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
    }

    public interface ISubNoteTable : IRelation<SubNote>;
}

namespace BTDB.Replication.Node.TestExtra
{
    public class ExtraNote
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
    }

    public interface IExtraNoteTable : IRelation<ExtraNote>;
}

namespace BTDB.Replication.Node.OtherDomain
{
    public class OtherNote
    {
        [PrimaryKey(1)] public ulong Id { get; set; }
    }

    public interface IOtherNoteTable : IRelation<OtherNote>;
}
