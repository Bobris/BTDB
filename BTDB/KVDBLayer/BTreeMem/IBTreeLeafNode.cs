using System;

namespace BTDB.KVDBLayer.BTreeMem;

interface IBTreeLeafNode
{
    ReadOnlyMemory<byte> GetKey(int idx);
    ReadOnlyMemory<byte> GetMemberValue(int idx);
}
