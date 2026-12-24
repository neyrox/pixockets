using System.Net;
using NUnit.Framework;
using Pixockets;
using UnitTests.Mock;

namespace UnitTests
{
    [TestFixture]
    public class InternalPacketsArePutBackToPoolTests
    {
        private MockSmartCallbacks _cbs;
        private MockBufferPool _bufferPool;
        private MockSock _bareSock;
        private SmartSock _sock;

        [SetUp]
        public void Setup()
        {
            _cbs = new MockSmartCallbacks();
            _bareSock = new MockSock();
            _bufferPool = new MockBufferPool();
            _sock = new SmartSock(_bufferPool, _bareSock, _cbs);
        }

        [TearDown]
        public void TearDown()
        {
            _sock.Close();
        }

        [Test]
        public void AcksPacketIsPutToPool()
        {
            var header = new PacketHeader();
            header.AddAck(1);
            header.AddAck(2);
            header.AddAck(3);

            TestWith(header);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void DuplicateFragmentIsReturnedWhileOriginalWaitsForReassembly(bool reliable)
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);

            var header = new PacketHeader();
            header.SetSeqNum(100);
            header.SetFrag(3, 0, 2);
            if (reliable)
                header.SetNeedAck();
            header.Length = (ushort)(header.HeaderLength + 1);

            var original = _bufferPool.Get(header.Length);
            header.WriteTo(original, 0);
            var duplicate = Utils.ToBuffer(original, _bufferPool);
            _bareSock.FakeReceive(original, 0, header.Length, endPoint);
            _bareSock.FakeReceive(duplicate.Array, duplicate.Offset, duplicate.Count, endPoint);

            var packet = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref packet));
            Assert.IsFalse(_bufferPool.Returned.Contains(original));
            Assert.IsTrue(_bufferPool.Returned.Contains(duplicate.Array));
        }

        [TestCase(0, 0, true)]
        [TestCase(2, 2, true)]
        [TestCase(0, 2, false)]
        public void InvalidFirstFragmentIsReturnedToPool(int fragNum, int fragCount, bool hasSeqNum)
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            _sock.Connect(endPoint.Address, endPoint.Port);

            var header = new PacketHeader();
            header.SetSessionId(123);
            if (hasSeqNum)
                header.SetSeqNum(100);
            header.SetFrag(3, (ushort)fragNum, (ushort)fragCount);
            header.Length = (ushort)(header.HeaderLength + 1);
            var buffer = _bufferPool.Get(header.Length);
            header.WriteTo(buffer, 0);
            _bareSock.FakeReceive(buffer, 0, header.Length, endPoint);

            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            Assert.IsTrue(_bufferPool.Returned.Contains(buffer));
            Assert.AreEqual(PixocketState.Connecting, _sock.State);
        }

        [TestCase(true)]
        [TestCase(false)]
        public void TruncatedFragmentHeaderCannotEstablishSession(bool lengthMatchesDatagram)
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            _sock.Connect(endPoint.Address, endPoint.Port);

            var header = new PacketHeader();
            header.SetSessionId(123);
            header.SetSeqNum(100);
            header.SetFrag(3, 0, 2);

            // The last byte is in the pooled buffer but outside the datagram.
            var length = header.HeaderLength - 1;
            header.Length = (ushort)(lengthMatchesDatagram ? length : header.HeaderLength);
            var buffer = _bufferPool.Get(header.HeaderLength);
            header.WriteTo(buffer, 0);
            _bareSock.FakeReceive(buffer, 0, length, endPoint);

            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            Assert.IsTrue(_bufferPool.Returned.Contains(buffer));
            Assert.AreEqual(PixocketState.Connecting, _sock.State);
        }

        [Test]
        public void WrongLengthPacketIsPutToPool()
        {
            var header = new PacketHeader();
            header.Length = 3;

            TestWith(header);
        }

        [Test]
        public void EmptyPacketIsPutToPool()
        {
            var header = new PacketHeader();

            TestWith(header);
        }

        private void TestWith(PacketHeader header)
        {
            header.Length = (ushort)header.HeaderLength;

            var buffer = _bufferPool.Get(header.Length);
            header.WriteTo(buffer, 0);

            _bareSock.FakeReceive(buffer, 0, header.Length, new IPEndPoint(IPAddress.Loopback, 23452));

            Utils.ReceiveAll(_sock);

            Assert.AreEqual(1, _bufferPool.Rented.Count);
            Assert.AreEqual(1, _bufferPool.Returned.Count);
            Assert.AreEqual(0, _bufferPool.Alien);
        }
    }
}
