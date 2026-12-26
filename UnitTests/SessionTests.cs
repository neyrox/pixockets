using NSubstitute;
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
    public class SessionTests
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
        public void ClientInitiallySendsEmptySessionIdAndConnectFlag()
        {
            // Connect Request
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            _sock.Connect(endPoint.Address, endPoint.Port);

            Assert.AreEqual(1, _bareSock.Sends.Count);
            Assert.AreEqual(0, _cbs.OnConnectCalls.Count);
            Assert.AreEqual(0, _cbs.OnDisconnectCalls.Count);
            var packet = _bareSock.LastSend;
            var header = new PacketHeader();
            header.Init(packet.Buffer, packet.Offset);

            Assert.AreEqual(PacketHeader.EmptySessionId, header.SessionId);
            Assert.IsTrue((header.Flags & PacketHeader.Connect) != 0);

            // Connect Response
            Utils.SendConnectResponse(_bareSock, endPoint, _bufferPool);
            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref receivedPacket));
            Assert.AreEqual(1, _cbs.OnConnectCalls.Count);

            _sock.Send(BitConverter.GetBytes(123456789), 0, 4, false);

            Assert.AreEqual(2, _bareSock.Sends.Count);
            Assert.AreEqual(1, _cbs.OnConnectCalls.Count);
            Assert.AreEqual(0, _cbs.OnDisconnectCalls.Count);

            packet = _bareSock.LastSend;
            header = new PacketHeader();
            header.Init(packet.Buffer, packet.Offset);

            Assert.AreEqual(427, header.SessionId);
        }

        [TestCase(23452)]
        [TestCase(23453)]
        public void ReconnectStartsNewSessionWithoutRetryingOldData(int port)
        {
            var first = new IPEndPoint(IPAddress.Loopback, 23452);
            var next = new IPEndPoint(IPAddress.Loopback, port);
            _sock.AckTimeout = -1;
            _sock.ConnectRequestResendPeriod = int.MaxValue;
            _sock.Connect(first.Address, first.Port);
            Utils.SendConnectResponse(_bareSock, first, _bufferPool);
            Assert.IsEmpty(Utils.ReceiveAll(_sock));

            _sock.Send(new byte[] { 1 }, 0, 1, true);
            _bareSock.Sends.Clear();

            _sock.Connect(next.Address, next.Port);
            _sock.Tick();

            Assert.AreEqual(1, _bareSock.Sends.Count);
            var request = _bareSock.LastSend;
            var header = new PacketHeader();
            header.Init(request.Buffer, request.Offset);
            Assert.AreEqual(next, request.EndPoint);
            Assert.AreEqual(PacketHeader.Connect, header.Flags);
            Assert.AreEqual(PacketHeader.EmptySessionId, header.SessionId);
            Assert.AreEqual(PixocketState.Connecting, _sock.State);
            Assert.AreEqual(1, _cbs.OnDisconnectCalls.Count);
            Assert.AreEqual(first, _cbs.OnDisconnectCalls[0].Item1);
            Assert.AreEqual(DisconnectReason.ConnectionReplaced, _cbs.OnDisconnectCalls[0].Item2);

            Utils.SendConnectResponse(_bareSock, next, _bufferPool);
            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            CollectionAssert.AreEqual(new[] { first, next }, _cbs.OnConnectCalls);

            _sock.Send(new byte[] { 2 }, 0, 1, false);
            var data = _bareSock.LastSend;
            header.Init(data.Buffer, data.Offset);
            Assert.AreEqual(next, data.EndPoint);
            Assert.AreEqual(0, header.SeqNum);
            Assert.AreEqual(2, data.Buffer[data.Offset + header.HeaderLength]);
        }

        [Test]
        public void ReconnectReplacesPendingConnection()
        {
            var first = new IPEndPoint(IPAddress.Loopback, 23452);
            var next = new IPEndPoint(IPAddress.Loopback, 23453);
            _sock.Connect(first.Address, first.Port);
            _sock.Connect(next.Address, next.Port);

            Utils.SendConnectResponse(_bareSock, first, _bufferPool);
            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            Assert.IsEmpty(_cbs.OnConnectCalls);
            Assert.AreEqual(1, _cbs.OnDisconnectCalls.Count);
            Assert.AreEqual(first, _cbs.OnDisconnectCalls[0].Item1);
            Assert.AreEqual(DisconnectReason.ConnectionReplaced, _cbs.OnDisconnectCalls[0].Item2);
            Assert.AreEqual(PixocketState.Connecting, _sock.State);
        }

        [Test]
        public void FailedReconnectKeepsCurrentSession()
        {
            var first = new IPEndPoint(IPAddress.Loopback, 23452);
            _sock.Connect(first.Address, first.Port);
            Utils.SendConnectResponse(_bareSock, first, _bufferPool);
            Assert.IsEmpty(Utils.ReceiveAll(_sock));

            Assert.Throws<ArgumentOutOfRangeException>(() => _sock.Connect(first.Address, -1));

            Assert.AreEqual(first, _sock.RemoteEndPoint);
            Assert.AreEqual(PixocketState.Connected, _sock.State);
            Assert.IsEmpty(_cbs.OnDisconnectCalls);
        }

        [Test]
        public void ReconnectFromPeerDisconnectKeepsNewSession()
        {
            var peer = new IPEndPoint(IPAddress.Loopback, 23452);
            var callbacks = Substitute.For<SmartReceiverBase>();
            _sock = new SmartSock(_bufferPool, _bareSock, callbacks);
            callbacks.When(c => c.OnDisconnect(peer, DisconnectReason.InitiatedByPeer, "Bye"))
                .Do(_ => _sock.Connect(peer.Address, peer.Port));

            _sock.Connect(peer.Address, peer.Port);
            Utils.SendConnectResponse(_bareSock, peer, _bufferPool);
            Utils.SendDisconnectRequest(_bareSock, peer, _bufferPool, "Bye");
            Assert.IsEmpty(Utils.ReceiveAll(_sock));

            Assert.AreEqual(PixocketState.Connecting, _sock.State);
            callbacks.Received(1).OnDisconnect(peer, Arg.Any<DisconnectReason>(), Arg.Any<string>());
            Utils.SendConnectResponse(_bareSock, peer, _bufferPool);
            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            Assert.AreEqual(PixocketState.Connected, _sock.State);
        }

        [Test]
        public void ServerRepliesWithFilledSessionId()
        {
            var clientEndPoint = new IPEndPoint(IPAddress.Loopback, 54321);
            Utils.SendConnectRequest(_bareSock, clientEndPoint, _bufferPool);

            ushort seqNum = 1;
            FakeSendPacket(0, 123456789, clientEndPoint, ref seqNum);

            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket));
            Assert.AreEqual(1, _cbs.OnConnectCalls.Count);
            Assert.AreEqual(0, _cbs.OnDisconnectCalls.Count);

            // Reply from server
            _sock.Send(clientEndPoint, BitConverter.GetBytes(123456789), 0, 4, false);

            Assert.AreEqual(2, _bareSock.Sends.Count);

            var packet = _bareSock.LastSend;
            var header = new PacketHeader();
            header.Init(packet.Buffer, packet.Offset);

            Assert.AreNotEqual(PacketHeader.EmptySessionId, header.SessionId);
        }

        [Test]
        public void InvalidPacketDoesNotEstablishSession()
        {
            var serverEndPoint = new IPEndPoint(IPAddress.Loopback, 23451);
            _sock.Connect(serverEndPoint.Address, serverEndPoint.Port);

            FakeConnectWithWrongLength(serverEndPoint, 123);

            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            Assert.AreEqual(PixocketState.Connecting, _sock.State);
            Assert.IsEmpty(_cbs.OnConnectCalls);
            Assert.IsEmpty(_cbs.OnDisconnectCalls);

            // The valid response uses a different session ID.
            Utils.SendConnectResponse(_bareSock, serverEndPoint, _bufferPool);

            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            Assert.AreEqual(PixocketState.Connected, _sock.State);
            Assert.AreEqual(new[] { serverEndPoint }, _cbs.OnConnectCalls);
        }

        [Test]
        public void InvalidConnectRequestDoesNotCreateServerSession()
        {
            var clientEndPoint = new IPEndPoint(IPAddress.Loopback, 54321);
            FakeConnectWithWrongLength(clientEndPoint, PacketHeader.EmptySessionId);

            // A data packet alone must not complete the invalid handshake.
            ushort seqNum = 1;
            FakeSendPacket(PacketHeader.EmptySessionId, 123456789, clientEndPoint, ref seqNum);

            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            Assert.IsEmpty(_bareSock.Sends);
            Assert.IsEmpty(_cbs.OnConnectCalls);
            Assert.IsEmpty(_cbs.OnDisconnectCalls);

            Utils.SendConnectRequest(_bareSock, clientEndPoint, _bufferPool);

            Assert.IsEmpty(Utils.ReceiveAll(_sock));
            Assert.AreEqual(1, _bareSock.Sends.Count);
            Assert.AreEqual(new[] { clientEndPoint }, _cbs.OnConnectCalls);
        }

        [Test]
        public void ServerDidNotConnectWhenClientSessionIdIsNotEmpty()
        {
            var clientEndPoint = new IPEndPoint(IPAddress.Loopback, 54321);

            ushort seqNum = 1;
            FakeSendPacket(123, 123456789, clientEndPoint, ref seqNum);

            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsFalse(_sock.Receive(ref receivedPacket));
            Assert.AreEqual(0, _cbs.OnConnectCalls.Count);
            Assert.AreEqual(0, _cbs.OnDisconnectCalls.Count);
        }

        [Test]
        public void ServerDropPacketWithChangedSessionId()
        {
            var clientEndPoint = new IPEndPoint(IPAddress.Loopback, 54321);
            Utils.SendConnectRequest(_bareSock, clientEndPoint, _bufferPool);

            ushort seqNum = 1;
            FakeSendPacket(0, 123456789, clientEndPoint, ref seqNum);

            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket));
            Assert.AreEqual(1, _cbs.OnConnectCalls.Count);
            Assert.AreEqual(0, _cbs.OnDisconnectCalls.Count);

            // Reply from server
            _sock.Send(clientEndPoint, BitConverter.GetBytes(123456789), 0, 4, false);

            Assert.AreEqual(2, _bareSock.Sends.Count);

            var packet = _bareSock.LastSend;
            var header = new PacketHeader();
            header.Init(packet.Buffer, packet.Offset);

            Assert.AreNotEqual(PacketHeader.EmptySessionId, header.SessionId);

            ushort otherSessionId = (ushort)(header.SessionId > 30000 ? 12345 : 45678);
            FakeSendPacket(otherSessionId, 123456789, clientEndPoint, ref seqNum);

            Assert.IsFalse(_sock.Receive(ref receivedPacket));
            Assert.AreEqual(1, _cbs.OnConnectCalls.Count);  // Only initial Connect
            Assert.AreEqual(0, _cbs.OnDisconnectCalls.Count);
        }

        [Test]
        public void ClientImbuesSessionId()
        {
            var serverEndPoint = new IPEndPoint(IPAddress.Loopback, 23451);
            _sock.Connect(serverEndPoint.Address, serverEndPoint.Port);

            _sock.Send(BitConverter.GetBytes(123456789), 0, 4, false);
            ushort seqNum = 1;
            FakeSendPacket(223, 1234567, serverEndPoint, ref seqNum);

            var receivedPacket = new ReceivedSmartPacket();
            Assert.IsTrue(_sock.Receive(ref receivedPacket));

            _sock.Send(BitConverter.GetBytes(123456789), 0, 4, false);

            var packet = _bareSock.LastSend;
            var header2 = new PacketHeader();
            header2.Init(packet.Buffer, packet.Offset);

            Assert.AreEqual(223, header2.SessionId);
        }

        private ArraySegment<byte> ToBuffer(MemoryStream ms)
        {
            return Utils.ToBuffer(ms, _bufferPool);
        }

        private void FakeConnectWithWrongLength(IPEndPoint endPoint, ushort sessionId)
        {
            var header = new PacketHeader();
            header.SetConnect();
            header.SetSessionId(sessionId);
            header.Length = (ushort)(header.HeaderLength + 1);
            var buffer = _bufferPool.Get(header.HeaderLength);
            header.WriteTo(buffer, 0);
            _bareSock.FakeReceive(buffer, 0, header.HeaderLength, endPoint);
        }

        private void FakeSendPacket(ushort sessionId, int payload, IPEndPoint serverEndPoint, ref ushort seqNum)
        {
            var header = new PacketHeader();
            header.SetSessionId(sessionId);
            header.SetSeqNum(seqNum++);
            header.Length = (ushort)(header.HeaderLength + 4);
            var ms = new MemoryStream();
            header.WriteTo(ms);
            ms.Write(BitConverter.GetBytes(payload), 0, 4);
            var buffer = Utils.ToBuffer(ms, _bufferPool);

            _bareSock.FakeReceive(buffer.Array, buffer.Offset, buffer.Count, serverEndPoint);
        }
    }
}
