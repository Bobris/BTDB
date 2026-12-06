namespace BTDB.ODBLayer;

public static class ObjectDBTransactionExtensions
{
    /// <summary>
    /// The application generation stored by
    /// <see cref="IObjectDB.InitializeRelations(System.Collections.Generic.IEnumerable{System.Type}, ulong, System.Action{IObjectDBTransaction, ulong})"/>,
    /// or 0 for a database that never stored one.
    /// </summary>
    public static ulong GetApplicationGeneration(this IObjectDBTransaction transaction) =>
        ObjectDB.ReadApplicationGeneration(transaction.KeyValueDBTransaction) ?? 0;
}
