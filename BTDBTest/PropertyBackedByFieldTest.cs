using System.Linq;
using BTDB.KVDBLayer;
using BTDB.ODBLayer;
using Xunit;

namespace BTDBTest;

/// Generated metadata reads the field directly instead of calling a getter which just returns it. That is possible only
/// when the field is of the same type, not static and declared in the same class as the property.
public class PropertyBackedByFieldTest
{
    public class RowBase
    {
        protected string InheritedField = "";
    }

    public class Row : RowBase
    {
        static int _shared;
        int _narrow;
        int _same;

        [PrimaryKey(1)] public ulong Id { get; set; }

        public long Wide
        {
            get => _narrow;
            set => _narrow = (int)value;
        }

        public int Shared
        {
            get => _shared;
            set => _shared = value;
        }

        public string Inherited
        {
            get => InheritedField;
            set => InheritedField = value;
        }

        public int Same
        {
            get => _same;
            set => _same = value;
        }
    }

    public interface IRowTable : IRelation<Row>
    {
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void PropertiesReturningOtherwiseTypedStaticOrInheritedFieldsAreStored(bool noEmit)
    {
        EventLayerRoundTripHelper.RunWithEmitMode(noEmit, () =>
        {
            using var kvDb = new InMemoryKeyValueDB();
            using (var db = new ObjectDB())
            {
                db.Open(kvDb, false);
                using var tr = db.StartTransaction();
                tr.GetRelation<IRowTable>()
                    .Upsert(new() { Id = 1, Wide = -2, Shared = 3, Inherited = "inherited", Same = 4 });
                tr.Commit();
            }

            new Row().Shared = 0;
            using (var db = new ObjectDB())
            {
                db.Open(kvDb, false);
                using var tr = db.StartTransaction();
                var row = tr.GetRelation<IRowTable>().Single();
                Assert.Equal(-2, row.Wide);
                Assert.Equal(3, row.Shared);
                Assert.Equal("inherited", row.Inherited);
                Assert.Equal(4, row.Same);
            }
        });
    }
}
