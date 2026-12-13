using System;
using BTDB.KVDBLayer;
using BTDB.ODBLayer;

namespace ODbDump.Visitor
{
    class ToConsoleFastVisitor : IODBFastVisitor
    {
        internal int _indent = 0;

        public void MarkCurrentKeyAsUsed(IKeyValueDBCursor cursor)
        {
        }

        public virtual void Print(string s)
        {
            Console.WriteLine(new string(' ', _indent * 2) + s);
        }
    }
}
