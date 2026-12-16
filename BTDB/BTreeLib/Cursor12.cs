using BTDB.Buffer;
using BTDB.Collections;
using BTDB.KVDBLayer;
using System;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using BTDB.StreamLayer;

namespace BTDB.BTreeLib;

class Cursor12 : ICursor
{
    RootNode12 _rootNode;
    StructList<CursorItem> _stack;

    public Cursor12(RootNode12 rootNode)
    {
        _rootNode = rootNode;
        _stack = new();
    }

    Cursor12(Cursor12 from)
    {
        _rootNode = from._rootNode;
        _stack = new(from._stack);
    }

    public void SetNewRoot(IRootNode artRoot)
    {
        var newRoot = (RootNode12)artRoot;
        if (_stack.Count > 0)
        {
            if (newRoot.Impl != _rootNode.Impl)
                throw new ArgumentException("SetNewRoot allows only same db instance");
            _stack[0]._node = newRoot.Root;
        }
        _rootNode = newRoot;
    }

    public long CalcIndex()
    {
        return BTreeImpl12.CalcIndex(_stack.AsSpan());
    }

    public ICursor Clone()
    {
        return new Cursor12(this);
    }

    public void UpdateKeySuffix(in ReadOnlySpan<byte> key)
    {
        AssertWritable();
        AssertValid();
        _rootNode.Impl.UpdateKeySuffix(_rootNode, ref _stack, key);
    }

    public void Erase()
    {
        AssertWritable();
        AssertValid();
        _rootNode.Impl.EraseRange(_rootNode, ref _stack, ref _stack);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    void AssertWritable()
    {
        if (!_rootNode.Writable)
        {
            TreeNodeUtils.ThrowCursorNotWritable();
        }
    }

    public long EraseTo(ICursor to)
    {
        AssertWritable();
        if (_rootNode != ((Cursor12)to)._rootNode)
            throw new ArgumentException("Both cursors must be from same transaction", nameof(to));
        if (!to.IsValid())
            throw new ArgumentException("Cursor must be valid", nameof(to));
        if (!IsValid())
            throw new ArgumentException("Cursor must be valid", "this");
        return _rootNode.Impl.EraseRange(_rootNode, ref _stack, ref ((Cursor12)to)._stack);
    }

    public bool FindExact(in ReadOnlySpan<byte> key)
    {
        return BTreeImpl12.FindExact(_rootNode, ref _stack, key);
    }

    public FindResult Find(in ReadOnlySpan<byte> key)
    {
        return BTreeImpl12.Find(_rootNode, ref _stack, key);
    }

    public bool FindFirst(in ReadOnlySpan<byte> keyPrefix)
    {
        return _rootNode.Impl.FindFirst(_rootNode, ref _stack, keyPrefix);
    }

    public long FindLastWithPrefix(in ReadOnlySpan<byte> keyPrefix)
    {
        var res = BTreeImpl12.FindLastWithPrefix(_rootNode, keyPrefix);
        SeekIndex(res);
        if (!KeyHasPrefix(keyPrefix))
        {
            Invalidate();
            return -1;
        }

        return res;
    }

    public int GetKeyLength()
    {
        if (_stack.Count == 0) return -1;
        ref var stackItem = ref _stack[_stack.Count - 1];
        ref var header = ref NodeUtils12.Ptr2NodeHeader(stackItem._node);
        if (header.HasLongKeys)
        {
            var keys = NodeUtils12.GetLongKeyPtrs(stackItem._node);
            return header._keyPrefixLength + TreeNodeUtils.ReadInt32Aligned(keys[stackItem._posInNode]);
        }

        var keyOffsets = NodeUtils12.GetKeySpans(stackItem._node, out var _);
        return header._keyPrefixLength + keyOffsets[stackItem._posInNode + 1] - keyOffsets[stackItem._posInNode];
    }

    public unsafe ReadOnlySpan<byte> GetKeyParts(out ReadOnlySpan<byte> keySuffix)
    {
        if (_stack.Count == 0)
        {
            keySuffix = ReadOnlySpan<byte>.Empty;
            return ReadOnlySpan<byte>.Empty;
        }

        ref var stackItem = ref _stack[_stack.Count - 1];
        ref var header = ref NodeUtils12.Ptr2NodeHeader(stackItem._node);
        if (header.HasLongKeys)
        {
            var keys = NodeUtils12.GetLongKeyPtrs(stackItem._node);
            var keyPtr = keys[stackItem._posInNode];
            var lenSuffix = TreeNodeUtils.ReadInt32Aligned(keyPtr);
            keySuffix = new Span<byte>((keyPtr + 4).ToPointer(), lenSuffix);
        }
        else
        {
            var keyOffsets = NodeUtils12.GetKeySpans(stackItem._node, out var keySuffixes);
            var ofs = keyOffsets[stackItem._posInNode];
            var lenSuffix = keyOffsets[stackItem._posInNode + 1] - ofs;
            keySuffix = keySuffixes.Slice(ofs, lenSuffix);
        }

        return NodeUtils12.GetPrefixSpan(stackItem._node);
    }

    public bool IsValid()
    {
        return _stack.Count != 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    void AssertValid()
    {
        if (_stack.Count == 0)
        {
            TreeNodeUtils.ThrowCursorHaveToBeValid();
        }
    }

    public unsafe ReadOnlySpan<byte> GetKey(scoped ref byte buffer, int bufferLength)
    {
        if (_stack.Count == 0) return ReadOnlySpan<byte>.Empty;
        ref var stackItem = ref _stack[_stack.Count - 1];
        ref var header = ref NodeUtils12.Ptr2NodeHeader(stackItem._node);
        if (header.HasLongKeys)
        {
            var keys = NodeUtils12.GetLongKeyPtrs(stackItem._node);
            var keyPtr = keys[stackItem._posInNode];
            var lenSuffix = TreeNodeUtils.ReadInt32Aligned(keyPtr);
            var len = header._keyPrefixLength + lenSuffix;
            var res = len <= bufferLength
                ? MemoryMarshal.CreateSpan(ref buffer, len)
                : GC.AllocateUninitializedArray<byte>(len, pinned: true).AsSpan(0, len);
            NodeUtils12.GetPrefixSpan(stackItem._node).CopyTo(res);
            new Span<byte>((keyPtr + 4).ToPointer(), lenSuffix).CopyTo(res[header._keyPrefixLength..]);
            return res;
        }
        else
        {
            var keyOffsets = NodeUtils12.GetKeySpans(stackItem._node, out var keySuffixes);
            var ofs = keyOffsets[stackItem._posInNode];
            var lenSuffix = keyOffsets[stackItem._posInNode + 1] - ofs;
            var len = header._keyPrefixLength + lenSuffix;
            var res = len <= bufferLength
                ? MemoryMarshal.CreateSpan(ref buffer, len)
                : GC.AllocateUninitializedArray<byte>(len, pinned: true).AsSpan(0, len);
            NodeUtils12.GetPrefixSpan(stackItem._node).CopyTo(res);
            keySuffixes.Slice(ofs, lenSuffix).CopyTo(res[header._keyPrefixLength..]);
            return res;
        }
    }

    public unsafe ReadOnlyMemory<byte> GetKeyMemory(ref Memory<byte> buffer, bool copy)
    {
        if (_stack.Count == 0) return default;
        ref var stackItem = ref _stack[_stack.Count - 1];
        ref var header = ref NodeUtils12.Ptr2NodeHeader(stackItem._node);
        if (header.HasLongKeys)
        {
            var keys = NodeUtils12.GetLongKeyPtrs(stackItem._node);
            var keyPtr = keys[stackItem._posInNode];
            var lenSuffix = TreeNodeUtils.ReadInt32Aligned(keyPtr);
            var len = header._keyPrefixLength + lenSuffix;
            if (len > buffer.Length)
            {
                buffer = GC.AllocateUninitializedArray<byte>(len);
            }

            var res = buffer[..len];
            NodeUtils12.GetPrefixSpan(stackItem._node).CopyTo(res.Span);
            new Span<byte>((keyPtr + 4).ToPointer(), lenSuffix).CopyTo(res.Span[header._keyPrefixLength..]);
            return res;
        }
        else
        {
            var keyOffsets = NodeUtils12.GetKeySpans(stackItem._node, out var keySuffixes);
            var ofs = keyOffsets[stackItem._posInNode];
            var lenSuffix = keyOffsets[stackItem._posInNode + 1] - ofs;
            var len = header._keyPrefixLength + lenSuffix;
            if (len > buffer.Length)
            {
                buffer = GC.AllocateUninitializedArray<byte>(len);
            }

            var res = buffer[..len];
            NodeUtils12.GetPrefixSpan(stackItem._node).CopyTo(res.Span);
            keySuffixes.Slice(ofs, lenSuffix).CopyTo(res.Span[header._keyPrefixLength..]);
            return res;
        }
    }

    public unsafe ReadOnlySpan<byte> GetKeySpan(scoped ref Span<byte> buffer, bool copy)
    {
        if (_stack.Count == 0) return default;
        ref var stackItem = ref _stack[_stack.Count - 1];
        ref var header = ref NodeUtils12.Ptr2NodeHeader(stackItem._node);
        if (header.HasLongKeys)
        {
            var keys = NodeUtils12.GetLongKeyPtrs(stackItem._node);
            var keyPtr = keys[stackItem._posInNode];
            var lenSuffix = TreeNodeUtils.ReadInt32Aligned(keyPtr);
            var len = header._keyPrefixLength + lenSuffix;
            if (len > buffer.Length)
            {
                buffer = GC.AllocateUninitializedArray<byte>(len);
            }

            var res = buffer[..len];
            NodeUtils12.GetPrefixSpan(stackItem._node).CopyTo(res);
            new Span<byte>((keyPtr + 4).ToPointer(), lenSuffix).CopyTo(res[header._keyPrefixLength..]);
            return res;
        }
        else
        {
            var keyOffsets = NodeUtils12.GetKeySpans(stackItem._node, out var keySuffixes);
            var ofs = keyOffsets[stackItem._posInNode];
            var lenSuffix = keyOffsets[stackItem._posInNode + 1] - ofs;
            var len = header._keyPrefixLength + lenSuffix;
            if (len > buffer.Length)
            {
                buffer = GC.AllocateUninitializedArray<byte>(len);
            }

            var res = buffer[..len];
            NodeUtils12.GetPrefixSpan(stackItem._node).CopyTo(res);
            keySuffixes.Slice(ofs, lenSuffix).CopyTo(res[header._keyPrefixLength..]);
            return res;
        }
    }

    public unsafe ReadOnlySpan<byte> GetKeySpan(Span<byte> buffer, bool copy)
    {
        if (_stack.Count == 0) return default;
        ref var stackItem = ref _stack[_stack.Count - 1];
        ref var header = ref NodeUtils12.Ptr2NodeHeader(stackItem._node);
        if (header.HasLongKeys)
        {
            var keys = NodeUtils12.GetLongKeyPtrs(stackItem._node);
            var keyPtr = keys[stackItem._posInNode];
            var lenSuffix = TreeNodeUtils.ReadInt32Aligned(keyPtr);
            var len = header._keyPrefixLength + lenSuffix;
            if (len > buffer.Length)
            {
                buffer = GC.AllocateUninitializedArray<byte>(len);
            }

            var res = buffer[..len];
            NodeUtils12.GetPrefixSpan(stackItem._node).CopyTo(res);
            new Span<byte>((keyPtr + 4).ToPointer(), lenSuffix).CopyTo(res[header._keyPrefixLength..]);
            return res;
        }
        else
        {
            var keyOffsets = NodeUtils12.GetKeySpans(stackItem._node, out var keySuffixes);
            var ofs = keyOffsets[stackItem._posInNode];
            var lenSuffix = keyOffsets[stackItem._posInNode + 1] - ofs;
            var len = header._keyPrefixLength + lenSuffix;
            if (len > buffer.Length)
            {
                buffer = GC.AllocateUninitializedArray<byte>(len);
            }

            var res = buffer[..len];
            NodeUtils12.GetPrefixSpan(stackItem._node).CopyTo(res);
            keySuffixes.Slice(ofs, lenSuffix).CopyTo(res[header._keyPrefixLength..]);
            return res;
        }
    }

    public bool KeyHasPrefix(in ReadOnlySpan<byte> prefix)
    {
        if (_stack.Count == 0)
            return false;
        if (prefix.Length == 0)
            return true;
        ref var stackItem = ref _stack[_stack.Count - 1];
        return BTreeImpl12.IsKeyPrefix(stackItem._node, stackItem._posInNode, prefix);
    }

    public int GetValueLength()
    {
        AssertValid();
        return 12;
    }

    public ReadOnlySpan<byte> GetValue()
    {
        AssertValid();
        var stackItem = _stack[_stack.Count - 1];
        var vals = NodeUtils12.GetLeafValues(stackItem._node);
        return vals.Slice(stackItem._posInNode * 12, 12);
    }

    public bool MoveNext()
    {
        if (_stack.Count == 0)
        {
            return FindFirst(new ReadOnlySpan<byte>());
        }

        return _rootNode.Impl.MoveNext(ref _stack);
    }

    public bool MovePrevious()
    {
        if (_stack.Count == 0)
        {
            return BTreeImpl12.MoveToLast(_rootNode.Root, ref _stack);
        }

        return _rootNode.Impl.MovePrevious(ref _stack);
    }

    public bool SeekIndex(long index)
    {
        _stack.Clear();
        if (index < 0)
        {
            return false;
        }

        return _rootNode.Impl.SeekIndex(index, _rootNode.Root, ref _stack);
    }

    public bool Upsert(in ReadOnlySpan<byte> key, in ReadOnlySpan<byte> content)
    {
        AssertWritable();
        return _rootNode.Impl.Upsert(_rootNode, ref _stack, key, content);
    }

    internal bool InsertAfterFind(FindResult position, in ReadOnlySpan<byte> key, in ReadOnlySpan<byte> content)
    {
        AssertWritable();
        AssertValid();
        return _rootNode.Impl.InsertAfterFind(_rootNode, ref _stack, position, key, content);
    }

    public bool WriteValue(in ReadOnlySpan<byte> content)
    {
        AssertWritable();
        AssertValid();
        return _rootNode.Impl.WriteValue(_rootNode, ref _stack, content);
    }

    public void RefreshNodes()
    {
        BTreeImpl12.RefreshNodes(_rootNode, _stack.AsSpan());
    }

    public void Invalidate()
    {
        _stack.Clear();
    }

    public void BuildTree(long keyCount, ref MemReader reader, BuildTreeCallback generator)
    {
        AssertWritable();
        Invalidate();
        _rootNode.Impl.BuildTree(_rootNode, keyCount, ref reader, generator);
    }

    public void ValueReplacer(ref ValueReplacerCtx ctx)
    {
        AssertWritable();
        if (_rootNode.Root == IntPtr.Zero)
            return;
        AssertValid();
        var newRoot = _rootNode.Impl.ValueReplacer(ref ctx, _stack.AsSpan(), 0);
        if (_rootNode.Root != newRoot)
        {
            _rootNode.Impl.Dereference(_rootNode.Root);
            _rootNode.Root = newRoot;
        }

        _stack.Clear();
    }

    public void TestTreeCorrectness()
    {
        BTreeImpl12.TestTreeCorrectness(_rootNode.Root, ref _stack);
    }

    public void FastIterate(ref Span<byte> buffer, ref long keyIndex, CursorIterateCallback callback)
    {
        if (_rootNode.Root == IntPtr.Zero)
            return;
        BTreeImpl12.FastIterate(0, _rootNode.Root, ref _stack, ref buffer, ref keyIndex, callback);
    }

    public void FastIterateNoCursor(ref Span<byte> buffer, ref long keyIndex, CursorIterateCallback callback)
    {
        if (_rootNode.Root == IntPtr.Zero)
            return;
        BTreeImpl12.FastIterateNoCursor(0, _rootNode.Root, ref _stack, ref buffer, ref keyIndex, callback);
    }
}
