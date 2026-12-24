using NUnit.Framework;
using Pixockets;
using System;
using System.IO;
using System.Net;
using System.Threading;
using Pixockets.Pools;
using UnitTests.Mock;

namespace UnitTests
{
    [TestFixture]
    public class ReliableSendTests
    {
        private MockSmartCallbacks _cbs;
        private BufferPoolBase _bufferPool;
        private MockSock _bareSock;
        private SmartSock _sock;

        [SetUp]
        public void Setup()
        {
            _cbs = new MockSmartCallbacks();
            _bareSock = new MockSock();
            _bufferPool = new ByteBufferPool();
            _sock = new SmartSock(_bufferPool, _bareSock, _cbs);
        }

        [TearDown]
        public void TearDown()
        {
            _sock.Close();
        }

        [Test]
        public void SendReliable()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);
            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref receivedPacket));

            var ms = new MemoryStream();
            ms.Write(BitConverter.GetBytes(123456789), 0, 4);
            var buffer = ms.ToArray();
            _sock.Send(endPoint, buffer, 0, buffer.Length, true);

            Assert.AreEqual(2, _bareSock.Sends.Count);

            var packetToSend = _bareSock.LastSend;
            var header = new PacketHeader();
            header.Init(packetToSend.Buffer, packetToSend.Offset);
            Assert.AreEqual(buffer.Length + header.HeaderLength, header.Length);
            Assert.AreEqual(123456789, BitConverter.ToInt32(packetToSend.Buffer, header.HeaderLength));
            Assert.AreEqual(0, header.SeqNum);
            Assert.IsTrue(header.GetNeedAck());
            Assert.IsFalse(packetToSend.PutBufferToPool, "Reliable packets should wait for Ack before going to pool");
        }

        [Test]
        public void ReceiveReliable()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);

            var buffer1 = FakeSentPacket(123);
            _bareSock.FakeReceive(buffer1, 0, buffer1.Length, endPoint);

            var buffer2 = FakeSentPacket(124);
            _bareSock.FakeReceive(buffer2, 0, buffer2.Length, endPoint);

            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket));
            Assert.IsTrue(_sock.Receive(ref receivedPacket));

            // Ack not sent yet, just connect response
            Assert.AreEqual(1, _bareSock.Sends.Count);
            _sock.Tick();
            // Ack sent
            Assert.AreEqual(2, _bareSock.Sends.Count);

            // Make sure ack sent
            var ackHeader = new PacketHeader();
            var packet = _bareSock.LastSend;
            ackHeader.Init(packet.Buffer, packet.Offset);
            Assert.GreaterOrEqual(packet.Buffer.Length, ackHeader.Length);
            Assert.GreaterOrEqual(packet.Buffer.Length, ackHeader.HeaderLength);
            Assert.Contains(123, ackHeader.Acks);
            Assert.Contains(124, ackHeader.Acks);
            Assert.IsFalse(ackHeader.GetNeedAck());
            Assert.IsTrue((ackHeader.Flags & PacketHeader.ContainsAck) != 0);
            Assert.IsFalse((ackHeader.Flags & PacketHeader.ContainsSeq) != 0, "No need to write SeqNum in pure Acknowledgement packet");
            Assert.IsTrue(ackHeader.SessionId != PacketHeader.EmptySessionId, "Acks should already have Non-Empty SessionId");
        }

        [Test]
        public void RetryAfterLostAckIsAcknowledgedWithoutRedelivery()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);
            var packet = new ReceivedSmartPacket();

            for (ushort seqNum = 0; seqNum <= 32; ++seqNum)
            {
                var buffer = Utils.ToBuffer(FakeSentPacket(seqNum), _bufferPool);
                _bareSock.FakeReceive(buffer.Array, buffer.Offset, buffer.Count, endPoint);
                Assert.IsTrue(_sock.Receive(ref packet));
                _bufferPool.Put(packet.Buffer);
            }

            _sock.Tick();
            _bareSock.Sends.Clear(); // The ack was lost.

            var retry = Utils.ToBuffer(FakeSentPacket(0), _bufferPool);
            _bareSock.FakeReceive(retry.Array, retry.Offset, retry.Count, endPoint);
            Assert.IsFalse(_sock.Receive(ref packet));

            _sock.Tick();
            Assert.AreEqual(1, _bareSock.Sends.Count);
            var header = new PacketHeader();
            header.Init(_bareSock.LastSend.Buffer, _bareSock.LastSend.Offset);
            CollectionAssert.AreEqual(new ushort[] { 0 }, header.Acks);
        }

        [Test]
        public void PendingAcksDoNotCarryOverToNextConnection()
        {
            var first = new IPEndPoint(IPAddress.Loopback, 23452);
            var second = new IPEndPoint(IPAddress.Loopback, 23453);
            var packet = new ReceivedSmartPacket();

            _sock.Connect(first.Address, first.Port);
            Utils.SendConnectResponse(_bareSock, first, _bufferPool);
            var buffer = Utils.ToBuffer(FakeSentPacket(0), _bufferPool);
            _bareSock.FakeReceive(buffer.Array, buffer.Offset, buffer.Count, first);
            Assert.IsTrue(_sock.Receive(ref packet));
            _bufferPool.Put(packet.Buffer);

            // Disconnect before Tick sends the pending ack.
            Utils.SendDisconnectRequest(_bareSock, first, _bufferPool);
            Assert.IsFalse(_sock.Receive(ref packet));
            Assert.AreEqual(PixocketState.NotConnected, _sock.State);

            _sock.Connect(second.Address, second.Port);
            Utils.SendConnectResponse(_bareSock, second, _bufferPool);
            buffer = Utils.ToBuffer(FakeSentPacket(1), _bufferPool);
            _bareSock.FakeReceive(buffer.Array, buffer.Offset, buffer.Count, second);
            Assert.IsTrue(_sock.Receive(ref packet));
            _bufferPool.Put(packet.Buffer);

            _sock.Tick();

            var ack = _bareSock.LastSend;
            var header = new PacketHeader();
            header.Init(ack.Buffer, ack.Offset);
            Assert.AreEqual(second, ack.EndPoint);
            CollectionAssert.AreEqual(new ushort[] { 1 }, header.Acks);
        }

        [Test]
        public void AcksSentWithPayload()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);

            var buffer1 = FakeSentPacket(234);
            _bareSock.FakeReceive(buffer1, 0, buffer1.Length, endPoint);

            var buffer2 = FakeSentPacket(235);
            _bareSock.FakeReceive(buffer2, 0, buffer2.Length, endPoint);

            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket));
            Assert.IsTrue(_sock.Receive(ref receivedPacket));

            // Ack not sent yet, just connect response
            Assert.AreEqual(1, _bareSock.Sends.Count);

            var payload = BitConverter.GetBytes(987654321);
            _sock.Send(endPoint, payload, 0, payload.Length, true);
            // Msg with acks sent
            Assert.AreEqual(2, _bareSock.Sends.Count);

            // Make sure ack sent
            var ackHeader = new PacketHeader();
            var packet = _bareSock.LastSend;
            ackHeader.Init(packet.Buffer, packet.Offset);
            Assert.GreaterOrEqual(packet.Buffer.Length, ackHeader.Length);
            Assert.GreaterOrEqual(packet.Buffer.Length, ackHeader.HeaderLength);
            Assert.Contains(234, ackHeader.Acks);
            Assert.Contains(235, ackHeader.Acks);
            Assert.IsTrue(ackHeader.GetNeedAck());
            Assert.IsTrue((ackHeader.Flags & PacketHeader.ContainsAck) != 0);
        }

        [TestCase(400, 199, 100, true, 150)]
        [TestCase(400, 201, 100, false, 150)]
        [TestCase(400, 200, 400, true, 0)]
        [TestCase(3, 2, 5, false, 0)]
        [TestCase(400, 201, 500, true, 150)]
        [TestCase(1100, 549, 1103, false, 255)]
        public void SendPrioritizesDataAndTickFlushesRemainingAcks(int maxPayload, int ackCount,
            int length, bool explicitEndPoint, int expectedPiggybackedAcks)
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            _sock.MaxPayload = maxPayload;
            _sock.Connect(endPoint.Address, endPoint.Port);
            Utils.SendConnectResponse(_bareSock, endPoint, _bufferPool);
            var received = new ReceivedSmartPacket();
            for (ushort i = 0; i < ackCount; i++)
            {
                var buffer = Utils.ToBuffer(FakeSentPacket(i), _bufferPool);
                _bareSock.FakeReceive(buffer.Array, buffer.Offset, buffer.Count, endPoint);
                Assert.IsTrue(_sock.Receive(ref received));
                _bufferPool.Put(received.Buffer);
            }

            _bareSock.Sends.Clear();
            var payload = new byte[length];
            new Random(42).NextBytes(payload);
            if (explicitEndPoint)
                _sock.Send(endPoint, payload, 0, length, true);
            else
                _sock.Send(payload, 0, length, true);

            Assert.AreEqual((length + maxPayload - 1) / maxPayload, _bareSock.Sends.Count);
            var data = new MemoryStream();
            int nextAck = 0;
            foreach (var packet in _bareSock.Sends)
            {
                var header = new PacketHeader();
                header.Init(packet.Buffer, packet.Offset);
                int size = packet.Length - header.HeaderLength;
                Assert.AreEqual(Math.Min(maxPayload, length - data.Length), size);
                Assert.LessOrEqual(size + header.Acks.Count * sizeof(ushort), maxPayload);
                Assert.IsTrue(header.GetNeedAck());
                data.Write(packet.Buffer, packet.Offset + header.HeaderLength, size);
                foreach (var ack in header.Acks)
                    Assert.AreEqual(nextAck++, ack);
            }

            CollectionAssert.AreEqual(payload, data.ToArray());
            Assert.AreEqual(expectedPiggybackedAcks, nextAck);

            _bareSock.Sends.Clear();
            _sock.Tick();
            foreach (var packet in _bareSock.Sends)
            {
                var header = new PacketHeader();
                header.Init(packet.Buffer, packet.Offset);
                Assert.AreEqual(header.HeaderLength, packet.Length);
                Assert.AreEqual(Math.Min(ackCount - nextAck, byte.MaxValue), header.Acks.Count);
                foreach (var ack in header.Acks)
                    Assert.AreEqual(nextAck++, ack);
            }

            Assert.AreEqual(ackCount, nextAck);
        }

        [Test]
        public void NextSendUsesPendingAcksAndTickSendsTheRestBeforeRetries()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            _sock.MaxPayload = 4;
            _sock.AckTimeout = -1;
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);
            var received = new ReceivedSmartPacket();
            for (ushort i = 0; i < 3; i++)
            {
                var buffer = Utils.ToBuffer(FakeSentPacket(i), _bufferPool);
                _bareSock.FakeReceive(buffer.Array, buffer.Offset, buffer.Count, endPoint);
                Assert.IsTrue(_sock.Receive(ref received));
                _bufferPool.Put(received.Buffer);
            }

            _bareSock.Sends.Clear();
            var payload = new byte[] { 1, 2 };
            _sock.Send(endPoint, payload, 0, payload.Length, true);
            _sock.Send(endPoint, payload, 0, payload.Length, false);
            _sock.Tick();

            Assert.AreEqual(4, _bareSock.Sends.Count);
            for (int i = 0; i < 3; i++)
            {
                var packet = _bareSock.Sends[i];
                var header = new PacketHeader();
                header.Init(packet.Buffer, packet.Offset);
                CollectionAssert.AreEqual(new ushort[] { (ushort)i }, header.Acks);
                Assert.AreEqual(i == 2 ? 0 : payload.Length, packet.Length - header.HeaderLength);
            }

            Assert.AreSame(_bareSock.Sends[0].Buffer, _bareSock.LastSend.Buffer);
        }

        [Test]
        public void ReSendAfterTimeout()
        {
            _sock.AckTimeout = 1;

            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);
            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref receivedPacket));

            var ms = new MemoryStream();
            ms.Write(BitConverter.GetBytes(123456789), 0, 4);
            var buffer = ms.ToArray();
            _sock.Send(endPoint, buffer, 0, buffer.Length, true);

            Thread.Sleep(20);
            _sock.Tick();

            Assert.AreEqual(3, _bareSock.Sends.Count);
            var packetToSend = _bareSock.LastSend;
            var header = new PacketHeader();
            header.Init(packetToSend.Buffer, packetToSend.Offset);
            Assert.AreEqual(buffer.Length + header.HeaderLength, header.Length);
            Assert.AreEqual(123456789, BitConverter.ToInt32(packetToSend.Buffer, header.HeaderLength));
            Assert.AreEqual(0, header.SeqNum);
            Assert.IsTrue(header.GetNeedAck());
        }

        [Test]
        public void TruncatedAckDoesNotCancelRetransmission()
        {
            _sock.AckTimeout = -1;
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);
            var received = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref received));

            var payload = BitConverter.GetBytes(123456789);
            _sock.Send(endPoint, payload, 0, payload.Length, true);
            var sent = _bareSock.LastSend;
            var header = new PacketHeader();
            header.Init(sent.Buffer, sent.Offset);
            _bareSock.Sends.Clear();

            // The sequence number is in the pooled buffer but outside the datagram.
            var ack = new PacketHeader();
            ack.SetSessionId(header.SessionId);
            ack.AddAck(header.SeqNum);
            ack.Length = (ushort)(ack.HeaderLength - sizeof(ushort));
            var buffer = _bufferPool.Get(ack.HeaderLength);
            ack.WriteTo(buffer, 0);
            _bareSock.FakeReceive(buffer, 0, ack.Length, endPoint);
            Assert.IsFalse(_sock.Receive(ref received));

            _sock.Tick();
            Assert.AreEqual(1, _bareSock.Sends.Count);
            Assert.AreSame(sent.Buffer, _bareSock.LastSend.Buffer);

            ack.Length = (ushort)ack.HeaderLength;
            buffer = _bufferPool.Get(ack.HeaderLength);
            ack.WriteTo(buffer, 0);
            _bareSock.FakeReceive(buffer, 0, ack.Length, endPoint);
            Assert.IsFalse(_sock.Receive(ref received));

            _sock.Tick();
            Assert.AreEqual(1, _bareSock.Sends.Count);
        }

        [Test]
        public void NotReSendAfterAckAndTimeout()
        {
            _sock.AckTimeout = 1;

            var remoteEndPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            Utils.SendConnectRequest(_bareSock, remoteEndPoint, _bufferPool);
            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref receivedPacket));

            var buffer = BitConverter.GetBytes(123456789);
            _sock.Send(remoteEndPoint, buffer, 0, buffer.Length, true);

            var sent = _bareSock.Sends[1];
            var headerSent = new PacketHeader();
            headerSent.Init(sent.Buffer, sent.Offset);

            var ackHeader = new PacketHeader();
            ackHeader.AddAck(headerSent.SeqNum);
            ackHeader.Length = (ushort)ackHeader.HeaderLength;
            buffer = _bufferPool.Get(ackHeader.Length);
            ackHeader.WriteTo(buffer, 0);
            _bareSock.FakeReceive(buffer, 0, ackHeader.Length, new IPEndPoint(IPAddress.Loopback, 23452));

            receivedPacket = new ReceivedSmartPacket();
            // Just ack in the packet, no payload
            Assert.IsFalse(_sock.Receive(ref receivedPacket));

            Thread.Sleep(20);
            _sock.Tick();

            Assert.AreEqual(2, _bareSock.Sends.Count);
        }

        private static byte[] FakeSentPacket(ushort seqNum)
        {
            var header = new PacketHeader();
            header.SetNeedAck();
            header.SetSeqNum(seqNum);
            header.Length = (ushort)(header.HeaderLength + 4);
            var ms = new MemoryStream();
            header.WriteTo(ms);
            ms.Write(BitConverter.GetBytes(456 * seqNum), 0, 4);
            var buffer = ms.ToArray();
            return buffer;
        }
    }
}
