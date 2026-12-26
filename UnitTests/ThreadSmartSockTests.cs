using System;
using NSubstitute;
using NUnit.Framework;
using Pixockets;
using System.Net;
using System.Threading;
using UnitTests.Mock;

namespace UnitTests
{
    [TestFixture]
    public class ThreadSmartSockTests
    {
        private SmartReceiverBase _cbs;
        private MockBufferPool _bufferPool;
        private MockSock _bareSock;
        private ThreadSmartSock _threadSmartSock;

        [SetUp]
        public void Setup()
        {
            _cbs = Substitute.For<SmartReceiverBase>();
            _bareSock = new MockSock();
            _bufferPool = new MockBufferPool();
            _threadSmartSock = new ThreadSmartSock(_bufferPool, _bareSock, _cbs);
        }

        [TearDown]
        public void TearDown()
        {
            _threadSmartSock.Close();
        }

        [Test]
        public void TickDispatchesConnectionEventsInArrivalOrder()
        {
            var first = new IPEndPoint(IPAddress.Loopback, 23452);
            var second = new IPEndPoint(IPAddress.Loopback, 23453);
            _threadSmartSock.OnConnect(first);
            _threadSmartSock.OnDisconnect(first, DisconnectReason.InitiatedByPeer, "Bye");
            _threadSmartSock.OnConnect(second);

            Assert.IsEmpty(_cbs.ReceivedCalls());
            _threadSmartSock.Tick();

            Received.InOrder(() =>
            {
                _cbs.OnConnect(first);
                _cbs.OnDisconnect(first, DisconnectReason.InitiatedByPeer, "Bye");
                _cbs.OnConnect(second);
            });
        }

        [Test]
        public void ThreadSmartSockRedirects()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);

            Assert.AreEqual(PixocketState.NotConnected, _threadSmartSock.State);

            _threadSmartSock.Connect(endPoint.Address, endPoint.Port);  // NotConnected -> Connecting

            Thread.Sleep(50);

            Assert.AreEqual(PixocketState.Connecting, _threadSmartSock.State);
            Assert.AreEqual(_bareSock.RemoteEndPoint, endPoint);

            _threadSmartSock.Close();

            Thread.Sleep(50);

            Assert.AreEqual(1, _bareSock.CloseCalls);
        }

        [TestCase(23452)]
        [TestCase(23453)]
        public void ReconnectAfterDisconnectReceivesPackets(int port)
        {
            var first = new IPEndPoint(IPAddress.Loopback, 23452);
            var next = new IPEndPoint(IPAddress.Loopback, port);

            _threadSmartSock.Connect(first.Address, first.Port);
            Utils.SendConnectResponse(_bareSock, first, _bufferPool);
            Assert.IsTrue(SpinWait.SpinUntil(() => _threadSmartSock.State == PixocketState.Connected, 1000));

            Utils.SendDisconnectRequest(_bareSock, first, _bufferPool, "Bye");
            Assert.IsTrue(SpinWait.SpinUntil(() => _threadSmartSock.State == PixocketState.NotConnected, 1000));

            _threadSmartSock.Connect(next.Address, next.Port);
            Utils.SendConnectResponse(_bareSock, next, _bufferPool);
            Assert.IsTrue(SpinWait.SpinUntil(() => _threadSmartSock.State == PixocketState.Connected, 1000));

            var buffer = Utils.CreatePacket(42);
            _bareSock.FakeReceive(buffer, 0, buffer.Length, next);
            var packet = new ReceivedSmartPacket();
            Assert.IsTrue(SpinWait.SpinUntil(() => _threadSmartSock.Receive(ref packet), 1000));
            Assert.AreEqual(next, packet.EndPoint);
            Assert.AreEqual(42, BitConverter.ToInt32(packet.Buffer, packet.Offset));

            _threadSmartSock.Tick();
            Received.InOrder(() =>
            {
                _cbs.OnConnect(first);
                _cbs.OnDisconnect(first, DisconnectReason.InitiatedByPeer, "Bye");
                _cbs.OnConnect(next);
            });
        }

        [Test]
        public void ReconnectDiscardsUnreadDataAndPreservesConnectionEvents()
        {
            var peer = new IPEndPoint(IPAddress.Loopback, 23452);
            var old = Utils.ToBuffer(Utils.CreatePacket(1), _bufferPool);
            Utils.SendConnectResponse(_bareSock, peer, _bufferPool);
            _bareSock.FakeReceive(old.Array, old.Offset, old.Count, peer);

            _threadSmartSock.Connect(peer.Address, peer.Port);
            Assert.IsTrue(SpinWait.SpinUntil(() => _threadSmartSock.State == PixocketState.Connected, 1000));

            _threadSmartSock.Connect(peer.Address, peer.Port);
            Assert.AreEqual(PixocketState.Connecting, _threadSmartSock.State);
            var packet = new ReceivedSmartPacket();
            Assert.IsFalse(_threadSmartSock.Receive(ref packet));
            Assert.IsTrue(_bufferPool.Returned.Contains(old.Array));

            Utils.SendConnectResponse(_bareSock, peer, _bufferPool);
            Assert.IsTrue(SpinWait.SpinUntil(() => _threadSmartSock.State == PixocketState.Connected, 1000));
            _threadSmartSock.Tick();
            Received.InOrder(() =>
            {
                _cbs.OnConnect(peer);
                _cbs.OnDisconnect(peer, DisconnectReason.ConnectionReplaced, Arg.Any<string>());
                _cbs.OnConnect(peer);
            });
        }

        [Test]
        public void ThreadSmartSockSends()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            _threadSmartSock.Listen(9876);
            Utils.SendConnectRequest(_bareSock, endPoint, _bufferPool);
            WaitSend(1);

            var buffer = Utils.ToBuffer(BitConverter.GetBytes(1234567890), _bufferPool);

            _threadSmartSock.Send(endPoint, buffer.Array, buffer.Offset, buffer.Count, true, true);

            WaitSend(2);

            Assert.AreEqual(2, _bareSock.Sends.Count);  // Connect response + test packet
            Assert.AreEqual(2, _bufferPool.Returned.Count);  // test packet itself + wrapped version
        }

        [Test]
        public void ThreadSmartSockReceives()
        {
            var endPoint = new IPEndPoint(IPAddress.Loopback, 23452);
            _threadSmartSock.Connect(endPoint.Address, endPoint.Port);  // NotConnected -> Connecting
            Utils.SendConnectResponse(_bareSock, endPoint, _bufferPool);
            WaitConnect();

            var buffer = Utils.CreatePacket(1234567890);

            _bareSock.FakeReceive(buffer, 0, buffer.Length, endPoint);

            var receivedPacket = new ReceivedSmartPacket();

            for (int i = 0; i < 1000; i++)
            {
                if (_threadSmartSock.Receive(ref receivedPacket))
                    break;

                Thread.Sleep(1);
            }

            Assert.IsNotNull(receivedPacket.Buffer);
            Assert.IsFalse(_threadSmartSock.Receive(ref receivedPacket));
            Assert.AreSame(buffer, receivedPacket.Buffer);
        }

        private void WaitSend(int count)
        {
            for (int i = 0; i < 1000; i++)
            {
                if (_bareSock.Sends.Count < count)
                    Thread.Sleep(1);
                else
                    break;
            }
        }

        private void WaitConnect()
        {
            for (int i = 0; i < 1000; i++)
            {
                if (_threadSmartSock.State == PixocketState.Connected)
                    break;

                Thread.Sleep(1);
            }
        }
    }
}
