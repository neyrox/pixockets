using NUnit.Framework;
using Pixockets;
using System;
using System.IO;
using System.Net;
using Pixockets.Pools;
using UnitTests.Mock;

namespace UnitTests
{
    [TestFixture]
    public class SequenceTests
    {
        private MockSmartCallbacks _cbs;
        private MockSock _bareSock;
        private BufferPoolBase _bufferPool;
        private SmartSock _sock;
        private IPEndPoint _endPoint;

        [SetUp]
        public void Setup()
        {
            _cbs = new MockSmartCallbacks();
            _bareSock = new MockSock();
            _bufferPool = new ByteBufferPool();
            _sock = new SmartSock(_bufferPool, _bareSock, _cbs);
            _endPoint = new IPEndPoint(IPAddress.Loopback, 23452);

            Utils.SendConnectRequest(_bareSock, _endPoint, _bufferPool);
        }

        [TearDown]
        public void TearDown()
        {
            _sock.Close();
        }

        [Test]
        public void InOrderArrival()
        {
            SendPacket(0);
            SendPacket(1);

            var receivedPacket1 = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket1));
            Assert.IsTrue(receivedPacket1.InOrder);

            var receivedPacket2 = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket2));
            Assert.IsTrue(receivedPacket2.InOrder);
        }

        [Test]
        public void OutOfOrderArrival()
        {
            SendPacket(2);
            SendPacket(1);

            var receivedPacket1 = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket1));
            Assert.IsTrue(receivedPacket1.InOrder);

            var receivedPacket2 = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket2));
            Assert.IsFalse(receivedPacket2.InOrder);
        }

        [Test]
        public void CrossingEdgeOrderArrival1()
        {
            SendPacket(20000);
            SendPacket(40000);
            SendPacket(65535);
            SendPacket(0);

            var receivedPackets = Utils.ReceiveAll(_sock);

            Assert.AreEqual(4, receivedPackets.Count);
            Assert.IsTrue(receivedPackets[2].InOrder);
            Assert.IsTrue(receivedPackets[3].InOrder);
        }

        [Test]
        public void CrossingEdgeOrderArrival3()
        {
            SendPacket(20000);
            SendPacket(40000);
            SendPacket(65534);
            SendPacket(1);

            var receivedPackets = Utils.ReceiveAll(_sock);

            Assert.AreEqual(4, receivedPackets.Count);
            Assert.IsTrue(receivedPackets[2].InOrder);
            Assert.IsTrue(receivedPackets[3].InOrder);
        }

        [Test]
        public void ZigZagOrderArrival()
        {
            SendPacket(1);
            SendPacket(3);
            SendPacket(2);
            SendPacket(4);

            var receivedPackets = Utils.ReceiveAll(_sock);

            Assert.AreEqual(4, receivedPackets.Count);
            Assert.IsTrue(receivedPackets[0].InOrder);
            Assert.IsTrue(receivedPackets[1].InOrder);
            Assert.IsFalse(receivedPackets[2].InOrder);
            Assert.IsTrue(receivedPackets[3].InOrder);
        }

        [Test]
        public void ZigZagCrossingEdgeOrderArrival()
        {
            SendPacket(20000);
            SendPacket(40000);
            SendPacket(65535);
            SendPacket(0);
            SendPacket(65534);
            SendPacket(1);

            var receivedPackets = Utils.ReceiveAll(_sock);

            Assert.AreEqual(6, receivedPackets.Count);
            Assert.IsTrue(receivedPackets[0].InOrder);
            Assert.IsTrue(receivedPackets[1].InOrder);
            Assert.IsTrue(receivedPackets[2].InOrder);
            Assert.IsTrue(receivedPackets[3].InOrder);
            Assert.IsFalse(receivedPackets[4].InOrder);
            Assert.IsTrue(receivedPackets[5].InOrder);
        }

        [Test]
        public void ResetOrderArrival()
        {
            SendPacket(40000);
            SendPacket(40001);

            var receivedPackets = Utils.ReceiveAll(_sock);

            Assert.AreEqual(2, receivedPackets.Count);
            Assert.IsTrue(receivedPackets[0].InOrder);
            Assert.IsTrue(receivedPackets[1].InOrder);
        }

        [Test]
        public void HugeGapOrderArrival()
        {
            SendPacket(1);
            SendPacket(65000);

            var receivedPackets = Utils.ReceiveAll(_sock);

            Assert.AreEqual(2, receivedPackets.Count);
            Assert.IsTrue(receivedPackets[0].InOrder);
            Assert.IsFalse(receivedPackets[1].InOrder);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void FragmentedPacketCompletedAfterNewerPacketIsOutOfOrder(bool reliable)
        {
            SendFragment(100, 0, reliable);
            SendPacket(102);
            SendFragment(101, 1, reliable);
            SendPacket(103);

            var packets = Utils.ReceiveAll(_sock);
            Assert.AreEqual(3, packets.Count);
            Assert.IsTrue(packets[0].InOrder);
            Assert.AreEqual(2, packets[1].Length);
            Assert.IsFalse(packets[1].InOrder);
            Assert.IsTrue(packets[2].InOrder);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void SwappedFragmentsAcrossWrapAreInOrder(bool reliable)
        {
            SendFragment(0, 1, reliable);
            SendFragment(65535, 0, reliable);

            var packets = Utils.ReceiveAll(_sock);
            Assert.AreEqual(1, packets.Count);
            Assert.IsTrue(packets[0].InOrder);
        }

        [Test]
        public void LatePacketDoesNotMoveReceiveWindowBack()
        {
            SendPacket(3);
            SendPacket(1);
            SendPacket(2);

            var packets = Utils.ReceiveAll(_sock);
            Assert.AreEqual(3, packets.Count);
            Assert.IsTrue(packets[0].InOrder);
            Assert.IsFalse(packets[1].InOrder);
            Assert.IsFalse(packets[2].InOrder);
        }

        [Test]
        public void LatePacketAcrossWrapIsDeliveredOnce()
        {
            SendPacket(65534);
            for (int i = 0; i < 64; ++i)
            {
                SendPacket(i);
            }

            SendPacket(65535);
            SendPacket(65534);
            SendPacket(65535);

            var packets = Utils.ReceiveAll(_sock);
            Assert.AreEqual(66, packets.Count);
            Assert.IsFalse(packets[65].InOrder);
        }

        [Test]
        public void DuplicateHistoryCoversLast512SequenceNumbers()
        {
            var state = new SequenceState();
            state.RegisterIncoming(0);
            state.RegisterIncoming(511);
            Assert.IsTrue(state.IsDuplicate(0));

            state.RegisterIncoming(512);
            Assert.IsFalse(state.IsDuplicate(0));
            Assert.IsTrue(state.IsDuplicate(512));
        }

        [Test]
        public void OldPacketDoesNotMarkMissingPacketInCurrentWindow()
        {
            var state = new SequenceState();
            state.RegisterIncoming(510);
            state.RegisterIncoming(512);

            // 65535 and 511 share a slot across the wrap.
            Assert.IsFalse(state.IsDuplicate(65535));
            state.RegisterIncoming(65535);
            Assert.IsFalse(state.IsDuplicate(511));
            state.RegisterIncoming(511);
            Assert.IsTrue(state.IsDuplicate(511));
            Assert.IsFalse(state.IsDuplicate(65535));
        }

        [Test]
        public void SequenceNumberCanBeReusedAfterFullCycle()
        {
            var state = new SequenceState();
            state.RegisterIncoming(0);
            state.RegisterIncoming(1);
            state.RegisterIncoming(20000);
            state.RegisterIncoming(40000);
            state.RegisterIncoming(65535);

            Assert.IsFalse(state.IsDuplicate(0));
            state.RegisterIncoming(0);
            Assert.IsTrue(state.IsDuplicate(0));

            state.RegisterIncoming(2);
            Assert.IsFalse(state.IsDuplicate(1));
            state.RegisterIncoming(1);
            Assert.IsTrue(state.IsDuplicate(1));

            state.Strip();
            state.RegisterIncoming(2);
            Assert.IsFalse(state.IsDuplicate(1));
        }

        [Test]
        public void SerialDuplicatesDetected()
        {
            SendPacket(1);
            SendPacket(1);
            var receivedPackets = Utils.ReceiveAll(_sock);
            Assert.AreEqual(1, receivedPackets.Count);

            SendPacket(1);
            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref receivedPacket));
        }

        [Test]
        public void InterleavedDuplicatesDetected()
        {
            SendPacket(1);
            SendPacket(2);

            var receivedPackets = Utils.ReceiveAll(_sock);
            Assert.AreEqual(2, receivedPackets.Count);

            SendPacket(1);
            var receivedPacket1 = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref receivedPacket1));

            SendPacket(2);
            var receivedPacket2 = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref receivedPacket2));
        }

        private void SendFragment(ushort seqNum, ushort fragNum, bool reliable)
        {
            var header = new PacketHeader();
            header.SetSeqNum(seqNum);
            header.SetFrag(0, fragNum, 2);
            if (reliable)
            {
                header.SetNeedAck();
            }

            header.Length = (ushort)(header.HeaderLength + 1);
            var buffer = _bufferPool.Get(header.Length);
            header.WriteTo(buffer, 0);
            buffer[header.HeaderLength] = (byte)fragNum;
            _bareSock.FakeReceive(buffer, 0, header.Length, _endPoint);
        }

        private void SendPacket(int n)
        {
            var buffer = CreatePacket(n);
            _bareSock.FakeReceive(buffer.Array, buffer.Offset, buffer.Count, _endPoint);
        }

        private ArraySegment<byte> CreatePacket(int n)
        {
            var header = new PacketHeader();
            header.SetSeqNum((ushort)n);
            header.Length = (ushort)(header.HeaderLength + 4);
            var buffer = _bufferPool.Get(header.Length);
            var ms = new MemoryStream(buffer);
            header.WriteTo(ms);
            ms.Write(BitConverter.GetBytes(n), 0, 4);            
            return new ArraySegment<byte>(buffer, 0, header.Length);
        }
    }
}
