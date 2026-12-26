using System;
using System.Collections;
using System.Collections.Generic;
using System.Net;
using Pixockets.Pools;

namespace Pixockets
{
    public class SequenceState : IPoolable
    {
        public int LastActive;
        public ushort SessionId;

        private const int SequenceRange = 1 << 16;
        private const int ReceiveWindowSize = 512;
        private static readonly Random Rnd = new Random();

        private readonly List<NotAckedPacket> _notAcked = new List<NotAckedPacket>();
        private readonly List<FragmentedPacket> _frags = new List<FragmentedPacket>();
        private readonly List<ushort> _ackQueue = new List<ushort>();
        private readonly BitArray _received = new BitArray(ReceiveWindowSize);

        private bool _connected;
        private ushort _nextSeqNum;
        private ushort _nextFragId;

        // Every int value, including -1, is a valid position after wraparound.
        private int _latestReceivedSeqNum;
        private bool _hasReceivedSeqNum;

        private Pool<FragmentedPacket> _fragPacketsPool;
        private BufferPoolBase _buffersPool;
        private Pool<PacketHeader> _headersPool;

        public int AckLoad
        {
            get { return Math.Min(_ackQueue.Count, byte.MaxValue) * sizeof(ushort); }
        }

        public int FullAckLoad
        {
            get { return _ackQueue.Count * sizeof(ushort); }
        }

        public bool IsConnected
        {
            get { return SessionId != PacketHeader.EmptySessionId; }
        }

        public bool DisconnectRequestSent { get; set; }

        public void Init(BufferPoolBase buffersPool, Pool<FragmentedPacket> fragPacketsPool, Pool<PacketHeader> headersPool)
        {
            Init(buffersPool, fragPacketsPool, headersPool, (ushort)(Rnd.Next(ushort.MaxValue) + 1));
        }

        public void Init(BufferPoolBase buffersPool, Pool<FragmentedPacket> fragPacketsPool, Pool<PacketHeader> headersPool, ushort sessionId)
        {
            _buffersPool = buffersPool;
            _fragPacketsPool = fragPacketsPool;
            _headersPool = headersPool;
            LastActive = Environment.TickCount;
            SessionId = sessionId;
        }

        public bool CheckConnected()
        {
            if (!_connected && SessionId != PacketHeader.EmptySessionId)
            {
                _connected = true;
                return true;
            }

            return false;
        }

        public ushort NextSeqNum()
        {
            return _nextSeqNum++;
        }

        public ushort NextFragId()
        {
            return _nextFragId++;
        }

        internal bool MatchesFragmentSequence(PacketHeader header)
        {
            var frag = FindFragmentedPacket(header.FragId);
            // Wait for session validation before discarding stale buffers in AddFragment.
            if (frag == null || IsStale(frag, FirstFragmentSeqNum(header)))
                return true;

            return frag.FragCount == header.FragCount &&
                unchecked((ushort)(frag.FirstSeqNum + header.FragNum)) == header.SeqNum;
        }

        private int FirstFragmentSeqNum(PacketHeader header)
        {
            // Any fragment can arrive first, even across the 16-bit wrap.
            int seqNum = _hasReceivedSeqNum
                ? unchecked(_latestReceivedSeqNum + SequenceDelta(header.SeqNum))
                : header.SeqNum;
            return unchecked(seqNum - header.FragNum);
        }

        private static bool IsStale(FragmentedPacket frag, int seqNum)
        {
            // Reusing a FragId requires 65535 intervening messages with at least two fragments each.
            return unchecked(seqNum - frag.FirstSeqNum) >= frag.FragCount + 2 * (SequenceRange - 1);
        }

        public void AddFragment(byte[] buffer, int offset, int length, PacketHeader header)
        {
            var fragBuffer = new FragmentBuffer
            {
                Buffer = buffer,
                Offset = offset + header.HeaderLength,  // payload offset
                Length = length - header.HeaderLength,  // payload length
                FragNum = header.FragNum,
            };

            int first = FirstFragmentSeqNum(header);
            var frag = FindFragmentedPacket(header.FragId);
            if (frag != null && IsStale(frag, first))
            {
                _frags.Remove(frag);
                DiscardFragments(frag);
                frag = null;
            }

            if (frag == null)
            {
                frag = _fragPacketsPool.Get();
                frag.FragId = header.FragId;
                frag.FragCount = header.FragCount;
                frag.FirstSeqNum = first;
                _frags.Add(frag);
            }

            frag.LastActive = Environment.TickCount;

            // add fragment buffer to it
            frag.Buffers.Add(fragBuffer);

            // sort fragments
            var fragIdx = frag.Buffers.Count - 1;
            while (fragIdx > 0 &&
                frag.Buffers[fragIdx].FragNum < frag.Buffers[fragIdx - 1].FragNum)
            {
                Exch(frag, fragIdx - 1, fragIdx);
                fragIdx--;
            }

            // remove if duplicate
            if (fragIdx > 0 && frag.Buffers[fragIdx].FragNum == frag.Buffers[fragIdx - 1].FragNum)
            {
                frag.Buffers.RemoveAt(fragIdx);
                _buffersPool.Put(buffer);
            }
        }

        public bool CombineIfFull(PacketHeader header, IPEndPoint endPoint, ref ReceivedSmartPacket receivedPacket)
        {
            var frag = FindFragmentedPacket(header.FragId);
            if (frag == null || frag.Buffers.Count != frag.FragCount)
            {
                return false;
            }

            int fullLength = 0;
            var buffersCount = frag.FragCount;
            for (int i = 0; i < buffersCount; ++i)
            {
                fullLength += frag.Buffers[i].Length;
            }

            byte[] combinedBuffer = _buffersPool.Get(fullLength);
            var targetOffset = 0;
            for (int i = 0; i < buffersCount; ++i)
            {
                var srcBuffer = frag.Buffers[i];
                Array.Copy(srcBuffer.Buffer, srcBuffer.Offset, combinedBuffer, targetOffset, srcBuffer.Length);
                targetOffset += frag.Buffers[i].Length;
                _buffersPool.Put(srcBuffer.Buffer);
            }

            var lastSeqNum = unchecked((ushort)(frag.FirstSeqNum + frag.FragCount - 1));

            // TODO: optimize?
            _frags.Remove(frag);
            _fragPacketsPool.Put(frag);

            receivedPacket.Buffer = combinedBuffer;
            receivedPacket.Offset = 0;
            receivedPacket.Length = fullLength;
            receivedPacket.EndPoint = endPoint;
            receivedPacket.InOrder = SequenceDelta(lastSeqNum) >= 0;
            return true;
        }

        public void Tick(IPEndPoint endPoint, SockBase sock, int now, int ackTimeout, int fragmentTimeout)
        {
            while (_ackQueue.Count > 0)
            {
                var header = _headersPool.Get();
                AddAcks(header);
                header.SetSessionId(SessionId);
                header.Length = (ushort)header.HeaderLength;
                var buffer = _buffersPool.Get(header.Length);
                header.WriteTo(buffer, 0);
                sock.Send(endPoint, buffer, 0, header.Length, true);
                _headersPool.Put(header);
            }

            var notAckedCount = _notAcked.Count;
            for (int i = 0; i < notAckedCount; ++i)
            {
                var packet = _notAcked[i];
                if (now - packet.SendTicks > ackTimeout)
                {
                    sock.Send(endPoint, packet.Buffer, packet.Offset, packet.Length, false);
                    packet.SendTicks = now;
                    _notAcked[i] = packet;
                }
            }

            var packetsCount = _frags.Count;
            for (int i = packetsCount - 1; i >= 0; --i)
            {
                var frag = _frags[i];
                if (IsStale(frag, _latestReceivedSeqNum) ||
                    SmartSock.TimeDelta(frag.LastActive, now) > fragmentTimeout)
                {
                    _frags.RemoveAt(i);
                    DiscardFragments(frag);
                }
            }
        }

        public void AddAcks(PacketHeader header)
        {
            AddAcks(header, byte.MaxValue * sizeof(ushort));
        }

        internal void AddAcks(PacketHeader header, int availableBytes)
        {
            int acksPerPacket = Math.Min(AckLoad, availableBytes) / sizeof(ushort);
            // TODO: optimize if needed
            for (int i = 0; i < acksPerPacket; i++)
            {
                var seqNum = _ackQueue[i];
                header.AddAck(seqNum);
            }

            _ackQueue.RemoveRange(0, acksPerPacket);
        }

        public void AddNotAcked(NotAckedPacket packet)
        {
            _notAcked.Add(packet);
        }

        public void EnqueueAck(ushort seqNum)
        {
            _ackQueue.Add(seqNum);
        }

        public void ReceiveAck(List<ushort> acks)
        {
            var acksCount = acks.Count;
            for (int i = 0; i < acksCount; ++i)
            {
                var notAckedCount = _notAcked.Count;
                var ack = acks[i];

                for (int j = 0; j < notAckedCount; ++j)
                {
                    var packet = _notAcked[j];
                    if (packet.SeqNum == ack)
                    {
                        _notAcked.RemoveAt(j);
                        _buffersPool.Put(packet.Buffer);
                        break;
                    }
                }
            }
        }

        public void Strip()
        {
            var notAckedCount = _notAcked.Count;
            for (int i = 0; i < notAckedCount; ++i)
            {
                var packet = _notAcked[i];
                _buffersPool.Put(packet.Buffer);
            }

            _notAcked.Clear();
            _ackQueue.Clear();

            _connected = false;
            _nextSeqNum = 0;
            _nextFragId = 0;
            var fragCount = _frags.Count;
            for (int i = 0; i < fragCount; ++i)
            {
                DiscardFragments(_frags[i]);
            }

            _frags.Clear();

            _latestReceivedSeqNum = 0;
            _hasReceivedSeqNum = false;
            _received.SetAll(false);
            DisconnectRequestSent = false;
        }

        public void RegisterIncoming(ushort seqNum)
        {
            int delta = SequenceDelta(seqNum);
            if (delta <= -ReceiveWindowSize)
            {
                // Older packets share slots with packets still in the window.
                return;
            }

            if (!_hasReceivedSeqNum)
            {
                _latestReceivedSeqNum = seqNum;
                _hasReceivedSeqNum = true;
            }
            else if (delta > 0)
            {
                if (delta >= ReceiveWindowSize)
                {
                    _received.SetAll(false);
                }
                else
                {
                    // Clear skipped slots so late packets can still arrive for the first time.
                    int previous = unchecked((ushort)_latestReceivedSeqNum);
                    for (int i = 1; i < delta; ++i)
                    {
                        _received[(previous + i) % ReceiveWindowSize] = false;
                    }
                }

                _latestReceivedSeqNum = unchecked(_latestReceivedSeqNum + delta);
            }

            _received[seqNum % ReceiveWindowSize] = true;
        }

        public bool IsInOrder(ushort seqNum)
        {
            return SequenceDelta(seqNum) > 0;
        }

        public bool IsDuplicate(ushort seqNum)
        {
            int delta = SequenceDelta(seqNum);
            return delta <= 0 && delta > -ReceiveWindowSize && _received[seqNum % ReceiveWindowSize];
        }

        private int SequenceDelta(ushort seqNum)
        {
            if (!_hasReceivedSeqNum)
                return 1;

            // Use the shorter distance across the 16-bit wrap.
            int distance = unchecked((ushort)(seqNum - _latestReceivedSeqNum));
            return distance <= SequenceRange / 2 ? distance : distance - SequenceRange;
        }

        private void DiscardFragments(FragmentedPacket frag)
        {
            foreach (var fragment in frag.Buffers)
            {
                _buffersPool.Put(fragment.Buffer);
            }

            _fragPacketsPool.Put(frag);
        }

        private void Exch(FragmentedPacket frag, int i, int j)
        {
            var temp = frag.Buffers[i];
            frag.Buffers[i] = frag.Buffers[j];
            frag.Buffers[j] = temp;
        }

        private FragmentedPacket FindFragmentedPacket(ushort fragId)
        {
            foreach (var frag in _frags)
            {
                if (frag.FragId == fragId)
                    return frag;
            }

            return null;
        }
    }
}
