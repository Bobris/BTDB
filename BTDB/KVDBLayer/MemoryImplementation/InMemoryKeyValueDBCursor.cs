using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using BTDB.Collections;
using BTDB.KVDBLayer.BTreeMem;
using Microsoft.Extensions.ObjectPool;

namespace BTDB.KVDBLayer;

class InMemoryKeyValueDBCursor : IKeyValueDBCursorInternal
{
    InMemoryKeyValueDBTransaction? _transaction;
    StructList<NodeIdxPair> _stack;
    bool _modifiedFromLastFind;
    bool _removedCurrent;
    bool _modificationForbidden;
    bool _forbidPooling;
    internal bool Disposed;
    long _keyIndex;
    ReadOnlyMemory<byte> _removedKey;

    public static InMemoryKeyValueDBCursor Create(InMemoryKeyValueDBTransaction transaction, bool forbidPooling)
    {
        var cursor = forbidPooling ? new() : PooledCursors.Get();
        cursor._forbidPooling = forbidPooling;
        cursor.Disposed = false;
        cursor._transaction = transaction;
        cursor._keyIndex = -1;
        if (transaction.FirstCursor == null)
        {
            transaction.FirstCursor = cursor;
        }
        else
        {
            ((IKeyValueDBCursorInternal)transaction.LastCursor!).NextCursor = cursor;
            cursor.PrevCursor = (IKeyValueDBCursorInternal)transaction.LastCursor;
        }

        transaction.LastCursor = cursor;
        return cursor;
    }

    static readonly DefaultObjectPool<InMemoryKeyValueDBCursor> PooledCursors =
        new(new DefaultPooledObjectPolicy<InMemoryKeyValueDBCursor>(), 50);

    public void Dispose()
    {
        if (Interlocked.Exchange(ref Disposed, true)) return;
        var transaction = _transaction;
        if (transaction == null)
        {
            Debug.Fail("Transaction is already closed");
            return;
        }

        if (transaction.Reused1 == null)
        {
            Invalidate();
            transaction.Reused1 = this;
            return;
        }

        if (transaction.Reused2 == null)
        {
            Invalidate();
            transaction.Reused2 = this;
            return;
        }

        RealDispose(transaction);
    }

    internal void RealDispose(InMemoryKeyValueDBTransaction transaction)
    {
        var nextCursor = NextCursor;
        var prevCursor = PrevCursor;
        if (nextCursor == null)
        {
            if (prevCursor == null)
            {
                transaction.FirstCursor = null!;
                transaction.LastCursor = null!;
            }
            else
            {
                prevCursor.NextCursor = null;
                transaction.LastCursor = prevCursor;
            }
        }
        else
        {
            nextCursor.PrevCursor = prevCursor;
            if (prevCursor == null)
            {
                transaction.FirstCursor = nextCursor;
            }
            else
            {
                prevCursor.NextCursor = nextCursor;
            }
        }

        _stack.Clear();
        _modifiedFromLastFind = false;
        _removedCurrent = false;
        _transaction = null;
        NextCursor = null;
        PrevCursor = null;
        if (!_forbidPooling)
            PooledCursors.Return(this);
    }

    public IKeyValueDBTransaction Transaction => _transaction!;

    public bool FindFirstKey(in ReadOnlySpan<byte> prefix)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        _modifiedFromLastFind = false;
        if (_transaction!._btreeRoot!.FindKey(ref _stack, out _keyIndex, prefix, (uint)prefix.Length) ==
            FindResult.NotFound)
        {
            _keyIndex = -1;
            _stack.Clear();
            return false;
        }

        return true;
    }

    static bool CheckPrefixIn(in ReadOnlySpan<byte> prefix, in ReadOnlySpan<byte> key)
    {
        return BTreeRoot.KeyStartsWithPrefix(prefix, key);
    }

    ReadOnlySpan<byte> GetCurrentKeyFromStack()
    {
        EnsureValidCursor();
        var nodeIdxPair = _stack[^1];
        return ((IBTreeLeafNode)nodeIdxPair.Node).GetKey(nodeIdxPair.Idx).Span;
    }

    ReadOnlyMemory<byte> GetCurrentKeyFromStackAsMemory()
    {
        EnsureValidCursor();
        var nodeIdxPair = _stack[^1];
        return ((IBTreeLeafNode)nodeIdxPair.Node).GetKey(nodeIdxPair.Idx);
    }

    public bool FindLastKey(in ReadOnlySpan<byte> prefix)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        _modifiedFromLastFind = false;
        _keyIndex = _transaction!._btreeRoot!.FindLastWithPrefix(prefix);
        if (_keyIndex == -1)
        {
            _stack.Clear();
            return false;
        }

        _transaction._btreeRoot.FillStackByIndex(ref _stack, _keyIndex);
        if (!CheckPrefixIn(prefix, GetCurrentKeyFromStack()))
        {
            _keyIndex = -1;
            _stack.Clear();
            return false;
        }

        return true;
    }

    public bool FindPreviousKey(in ReadOnlySpan<byte> prefix)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        if (_modifiedFromLastFind)
        {
            if (FindKeyIndex(_keyIndex - 1) && CheckPrefixIn(prefix, GetCurrentKeyFromStack()))
            {
                return true;
            }
        }
        else
        {
            if (_keyIndex < 0) return FindLastKey(prefix);
            if (_transaction!._btreeRoot!.FindPreviousKey(ref _stack))
            {
                if (CheckPrefixIn(prefix, GetCurrentKeyFromStack()))
                {
                    _keyIndex--;
                    return true;
                }
            }
        }

        _keyIndex = -1;
        _stack.Clear();
        return false;
    }

    public bool FindNextKey(in ReadOnlySpan<byte> prefix)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        if (_modifiedFromLastFind)
        {
            if (!_removedCurrent) _keyIndex++;
            if (FindKeyIndex(_keyIndex) && CheckPrefixIn(prefix, GetCurrentKeyFromStack()))
            {
                return true;
            }
        }
        else
        {
            if (_keyIndex < 0) return FindFirstKey(prefix);
            if (_transaction!._btreeRoot!.FindNextKey(ref _stack))
            {
                if (CheckPrefixIn(prefix, GetCurrentKeyFromStack()))
                {
                    _keyIndex++;
                    return true;
                }
            }
        }

        _keyIndex = -1;
        _stack.Clear();
        return false;
    }

    public FindResult Find(in ReadOnlySpan<byte> key, uint prefixLen)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        _modifiedFromLastFind = false;
        var result = _transaction!._btreeRoot!.FindKey(ref _stack, out _keyIndex, key, prefixLen);
        if (result == FindResult.NotFound)
        {
            _keyIndex = -1;
            _stack.Clear();
        }

        return result;
    }

    public long GetKeyIndex()
    {
        if (_modifiedFromLastFind && _removedCurrent && _keyIndex != -1)
        {
            return _keyIndex - 1;
        }

        return _keyIndex;
    }

    public bool FindKeyIndex(in ReadOnlySpan<byte> prefix, long index)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        _modifiedFromLastFind = false;
        if (_transaction!._btreeRoot!.FindKey(ref _stack, out _keyIndex, prefix, (uint)prefix.Length) ==
            FindResult.NotFound)
        {
            _keyIndex = -1;
            _stack.Clear();
            return false;
        }

        _keyIndex += index;
        if (_keyIndex < 0 || _keyIndex >= _transaction._btreeRoot.CalcKeyCount())
        {
            _keyIndex = -1;
            _stack.Clear();
            return false;
        }

        _transaction._btreeRoot.FillStackByIndex(ref _stack, _keyIndex);
        if (!CheckPrefixIn(prefix, GetCurrentKeyFromStack()))
        {
            _keyIndex = -1;
            _stack.Clear();
            return false;
        }

        return true;
    }

    public bool FindKeyIndex(long index)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        _modifiedFromLastFind = false;
        _keyIndex = index;
        if (index < 0 || index >= _transaction!._btreeRoot!.CalcKeyCount())
        {
            _keyIndex = -1;
            _stack.Clear();
            return false;
        }

        _transaction._btreeRoot.FillStackByIndex(ref _stack, index);
        return true;
    }

    public bool KeyHasPrefix(in ReadOnlySpan<byte> prefix)
    {
        if (_keyIndex == -1) return false;
        ReadOnlySpan<byte> key = GetCurrentKeyFromStack();
        return key.StartsWith(prefix);
    }

    public void Invalidate()
    {
        _modifiedFromLastFind = false;
        _keyIndex = -1;
        _stack.Clear();
    }

    public bool IsValid()
    {
        return _keyIndex >= 0;
    }

    public KeyValuePair<uint, uint> GetStorageSizeOfCurrentKey()
    {
        EnsureValidCursor();
        var nodeIdxPair = _stack[^1];
        return new(
            (uint)((IBTreeLeafNode)nodeIdxPair.Node).GetKey(nodeIdxPair.Idx).Length,
            (uint)((IBTreeLeafNode)nodeIdxPair.Node).GetMemberValue(nodeIdxPair.Idx).Length);
    }

    public ReadOnlyMemory<byte> GetKeyMemory(ref Memory<byte> buffer, bool copy = false)
    {
        if (copy)
        {
            var key = GetCurrentKeyFromStackAsMemory();
            if (buffer.Length < key.Length) buffer = GC.AllocateUninitializedArray<byte>(key.Length);
            key.Span.CopyTo(buffer.Span);
            return buffer[..key.Length];
        }

        return GetCurrentKeyFromStackAsMemory();
    }

    public ReadOnlySpan<byte> GetKeySpan(scoped ref Span<byte> buffer, bool copy = false)
    {
        if (copy)
        {
            var key = GetCurrentKeyFromStack();
            if (buffer.Length < key.Length) buffer = GC.AllocateUninitializedArray<byte>(key.Length);
            key.CopyTo(buffer);
            return buffer[..key.Length];
        }

        return GetCurrentKeyFromStack();
    }

    public ReadOnlySpan<byte> GetKeySpan(Span<byte> buffer, bool copy = false)
    {
        EnsureValidCursor();
        var key = GetCurrentKeyFromStack();
        if (copy)
        {
            if (buffer.Length < key.Length)
            {
                var newBuffer = GC.AllocateUninitializedArray<byte>(key.Length);
                key.CopyTo(newBuffer);
                return newBuffer[..key.Length];
            }

            key.CopyTo(buffer);
            return buffer[..key.Length];
        }

        return key;
    }

    public bool IsValueCorrupted()
    {
        return false;
    }

    public ReadOnlyMemory<byte> GetValueMemory(ref Memory<byte> buffer, bool copy = false)
    {
        EnsureValidCursor();
        var nodeIdxPair = _stack[^1];
        var value = ((IBTreeLeafNode)nodeIdxPair.Node).GetMemberValue(nodeIdxPair.Idx);
        if (copy)
        {
            if (buffer.Length < value.Length) buffer = GC.AllocateUninitializedArray<byte>(value.Length);
            value.Span.CopyTo(buffer.Span);
            return buffer[..value.Length];
        }

        return value;
    }

    public ReadOnlySpan<byte> GetValueSpan(scoped ref Span<byte> buffer, bool copy = false)
    {
        EnsureValidCursor();
        var nodeIdxPair = _stack[^1];
        var value = ((IBTreeLeafNode)nodeIdxPair.Node).GetMemberValue(nodeIdxPair.Idx).Span;
        if (copy)
        {
            if (buffer.Length < value.Length) buffer = GC.AllocateUninitializedArray<byte>(value.Length);
            value.CopyTo(buffer);
            return buffer[..value.Length];
        }

        return value;
    }

    public void SetValue(in ReadOnlySpan<byte> value)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        // The value of the key after the erased one must not be overwritten instead
        if (_keyIndex == -1 || _modifiedFromLastFind && _removedCurrent)
            throw new InvalidOperationException("Current key is not valid");
        _transaction!.MakeWritable();
        if (_keyIndex != -1 && _stack.Count == 0)
        {
            _transaction._btreeRoot!.FillStackByIndex(ref _stack, _keyIndex);
        }

        var leaf = _stack[^1].Node;
        var key = ((IBTreeLeafNode)leaf).GetKey(_stack[^1].Idx);
        // Update through the root, so nodes shared with older snapshots are copied instead of modified
        var ctx = new CreateOrUpdateCtx
        {
            Key = key.Span,
            Value = value,
            Stack = ref _stack
        };
        _transaction._btreeRoot!.CreateOrUpdate(ref ctx);
        if (ReferenceEquals(leaf, _stack[^1].Node)) return;
        var cursor = (IKeyValueDBCursorInternal)_transaction.FirstCursor;
        while (cursor != null)
        {
            if (cursor != this)
            {
                ((InMemoryKeyValueDBCursor)cursor).RefreshStack();
            }

            cursor = cursor.NextCursor;
        }
    }

    void RefreshStack()
    {
        if (_stack.Count == 0 || _keyIndex < 0) return;
        var root = _transaction!._btreeRoot!;
        if (_keyIndex >= root.CalcKeyCount())
        {
            _stack.Clear();
            return;
        }

        root.FillStackByIndex(ref _stack, _keyIndex);
    }

    void EnsureValidCursor()
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        if (_keyIndex == -1 || _stack.Count == 0)
        {
            if (_modifiedFromLastFind && _keyIndex != -1)
            {
                if (FindKeyIndex(_keyIndex))
                {
                    return;
                }
            }

            throw new InvalidOperationException("Current key is not valid");
        }
    }

    public void EraseCurrent()
    {
        EnsureValidCursor();
        var keyIndexToRemove = (ulong)_keyIndex;
        var cursor = (IKeyValueDBCursorInternal)_transaction!.FirstCursor;
        while (cursor != null)
        {
            if (cursor != this)
            {
                cursor.NotifyRemove(keyIndexToRemove, keyIndexToRemove);
            }

            cursor = cursor.NextCursor;
        }

        _removedKey = GetCurrentKeyFromStackAsMemory().ToArray();
        _transaction.MakeWritable();

        _transaction._btreeRoot!.EraseRange((long)keyIndexToRemove, (long)keyIndexToRemove);
        _stack.Clear();
        _keyIndex = (long)keyIndexToRemove;
        _modifiedFromLastFind = true;
        _removedCurrent = true;
    }

    public long EraseUpTo(IKeyValueDBCursor to)
    {
        EnsureValidCursor();
        var trueTo = (InMemoryKeyValueDBCursor)to;
        trueTo.EnsureValidCursor();
        var firstKeyIndex = (ulong)GetKeyIndex();
        var lastKeyIndex = (ulong)trueTo.GetKeyIndex();
        if (lastKeyIndex < firstKeyIndex) return 0;

        var cursor = (IKeyValueDBCursorInternal)_transaction!.FirstCursor;
        while (cursor != null)
        {
            if (cursor != this && cursor != to)
            {
                cursor.NotifyRemove(firstKeyIndex, lastKeyIndex);
            }

            cursor = cursor.NextCursor;
        }

        _removedKey = GetCurrentKeyFromStackAsMemory().ToArray();
        trueTo._removedKey = trueTo.GetCurrentKeyFromStackAsMemory().ToArray();
        _transaction.MakeWritable();
        _transaction._btreeRoot!.EraseRange((long)firstKeyIndex, (long)lastKeyIndex);
        _stack.Clear();
        trueTo._stack.Clear();
        _keyIndex = (long)firstKeyIndex;
        trueTo._keyIndex = (long)firstKeyIndex;
        _modifiedFromLastFind = true;
        trueTo._modifiedFromLastFind = true;
        _removedCurrent = true;
        trueTo._removedCurrent = true;
        return (long)(lastKeyIndex - firstKeyIndex + 1);
    }

    public bool CreateOrUpdateKeyValue(in ReadOnlySpan<byte> key, in ReadOnlySpan<byte> value)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        var cursor = (IKeyValueDBCursorInternal)_transaction!.FirstCursor;
        while (cursor != null)
        {
            if (cursor != this)
            {
                cursor.PreNotifyUpsert();
            }

            cursor = cursor.NextCursor;
        }

        _modifiedFromLastFind = false;
        var ctx = new CreateOrUpdateCtx
        {
            Key = key,
            Value = value,
            Stack = ref _stack
        };
        _transaction.MakeWritable();
        _transaction._btreeRoot!.CreateOrUpdate(ref ctx);
        _keyIndex = ctx.KeyIndex;
        if (ctx.Created)
        {
            cursor = (IKeyValueDBCursorInternal)_transaction.FirstCursor;
            while (cursor != null)
            {
                if (cursor != this)
                {
                    ((InMemoryKeyValueDBCursor)cursor).NotifyInsert((ulong)_keyIndex, key);
                }

                cursor = cursor.NextCursor;
            }
        }

        return ctx.Created;
    }

    public UpdateKeySuffixResult UpdateKeySuffix(in ReadOnlySpan<byte> key, uint prefixLen)
    {
        ObjectDisposedException.ThrowIf(Disposed, this);
        var cursor = (IKeyValueDBCursorInternal)_transaction!.FirstCursor;
        while (cursor != null)
        {
            if (cursor != this)
            {
                cursor.PreNotifyUpsert();
            }

            cursor = cursor.NextCursor;
        }

        _modifiedFromLastFind = false;
        var ctx = new UpdateKeySuffixCtx
        {
            Key = key,
            PrefixLen = prefixLen,
            Stack = ref _stack
        };
        _transaction.MakeWritable();
        _transaction._btreeRoot!.UpdateKeySuffix(ref ctx);
        _keyIndex = ctx.KeyIndex;
        if (ctx.Result is UpdateKeySuffixResult.NotFound or UpdateKeySuffixResult.NotUniquePrefix)
        {
            Invalidate();
        }

        return ctx.Result;
    }

    public void FastIterate(ref Span<byte> buffer, CursorIterateCallback callback)
    {
        _modificationForbidden = true;
        try
        {
            if (_modifiedFromLastFind && _keyIndex >= 0)
            {
                // Current key could be removed or moved by other cursor, continue from its index
                if (!FindKeyIndex(_keyIndex))
                {
                    return;
                }
            }
            else if (_keyIndex < 0 && !FindFirstKey([]))
            {
                return;
            }

            EnsureValidCursor();
            _transaction!._btreeRoot!.FastIterate(ref _stack, ref _keyIndex, ref buffer, callback);
            // Iterating past the last key pops the whole path, so the cursor is no longer on any key.
            if (_stack.Count == 0) Invalidate();
        }
        finally
        {
            _modificationForbidden = false;
        }
    }

    public void NotifyRemove(ulong startIndex, ulong endIndex)
    {
        if (_modificationForbidden) throw new BTDBException("DB cannot be modified during fast iteration");
        if (_keyIndex == -1) return;
        // A removal shifts the keys, so a path refilled since the last modification (SetValue) is stale too.
        _stack.Clear();
        if (!_modifiedFromLastFind)
        {
            _modifiedFromLastFind = true;
            _removedCurrent = false;
        }

        if ((ulong)_keyIndex >= startIndex && (ulong)_keyIndex <= endIndex)
        {
            if (!_removedCurrent)
            {
                _transaction!._btreeRoot!.FillStackByIndex(ref _stack, _keyIndex);
                _removedKey = GetCurrentKeyFromStackAsMemory().ToArray();
                _stack.Clear();
            }

            _keyIndex = (long)startIndex;
            _removedCurrent = true;
        }
        else if ((ulong)_keyIndex > endIndex)
        {
            _keyIndex -= (long)(endIndex - startIndex + 1);
        }
    }

    public void PreNotifyUpsert()
    {
        if (_modificationForbidden) throw new BTDBException("DB cannot be modified during fast iteration");
        if (_keyIndex == -1) return;
        _stack.Clear();
        if (!_modifiedFromLastFind)
        {
            _removedCurrent = false;
        }

        _modifiedFromLastFind = true;
    }

    public void NotifyInsert(ulong index)
    {
        if (_keyIndex != -1)
        {
            if ((ulong)_keyIndex >= index)
            {
                _keyIndex++;
            }
        }
    }

    void NotifyInsert(ulong index, in ReadOnlySpan<byte> key)
    {
        if (_keyIndex == -1) return;
        if (_removedCurrent && (ulong)_keyIndex == index)
        {
            // Inserted key lies between the same neighbours as the removed current key, so compare them
            var comparison = key.SequenceCompareTo(_removedKey.Span);
            if (comparison == 0)
            {
                _removedCurrent = false;
            }
            else if (comparison < 0)
            {
                _keyIndex++;
            }
        }
        else if ((ulong)_keyIndex >= index)
        {
            _keyIndex++;
        }
    }

    public IKeyValueDBCursorInternal? PrevCursor { get; set; }

    public IKeyValueDBCursorInternal? NextCursor { get; set; }

    public void NotifyWritableTransaction()
    {
        if (_modificationForbidden) throw new BTDBException("DB cannot be modified during fast iteration");
        RefreshStack();
    }
}
