using System;
using System.Net;
using System.Threading;
using Pixockets.Pools;

namespace Pixockets
{
    public class ThreadSmartSock : SmartReceiverBase
    {
        private readonly SmartSock _socket;
        private volatile bool _closing;
        private readonly object _ioLock = new object();
        private Thread _ioThread;
        private readonly ThreadSafeQueue<SmartPacketToSend> _sendQueue = new ThreadSafeQueue<SmartPacketToSend>();
        private readonly ThreadSafeQueue<ReceivedSmartPacket> _recvQueue = new ThreadSafeQueue<ReceivedSmartPacket>();
        private readonly ThreadSafeQueue<(IPEndPoint EndPoint, DisconnectReason? Reason, string Comment)> _connectionEvents =
            new ThreadSafeQueue<(IPEndPoint, DisconnectReason?, string)>();
        private readonly ThreadSafeQueue<ValueTuple<IPEndPoint, string>> _disconnectRequests = new ThreadSafeQueue<ValueTuple<IPEndPoint, string>>();
        private readonly ThreadSafeQueue<string> _disconnectAllRequests = new ThreadSafeQueue<string>();
        private readonly BufferPoolBase _buffersPool;
        private readonly SmartReceiverBase _callbacks;

        public PixocketState State { get; private set; }

        public ThreadSmartSock(BufferPoolBase buffersPool, SockBase subSock, SmartReceiverBase callbacks)
        {
            _socket = new SmartSock(buffersPool, subSock, this);
            _buffersPool = buffersPool;
            if (callbacks != null)
            {
                _callbacks = callbacks;
            }
            else
            {
                _callbacks = new NullSmartReceiver();
            }
        }

        public void Connect(IPAddress address, int port)
        {
            lock (_ioLock)
            {
                if (_closing)
                    return;

                _socket.Connect(address, port);
                if (_ioThread != null)
                    DiscardPendingPackets();

                State = _socket.State;
                StartIOThread();
            }
        }

        public void Listen(int port)
        {
            lock (_ioLock)
            {
                if (_closing)
                    return;

                _socket.Listen(port);
                StartIOThread();
            }
        }

        private void DiscardPendingPackets()
        {
            while (_sendQueue.TryTake(out var pending))
            {
                if (pending.PutBufferToPool)
                    _buffersPool.Put(pending.Buffer);
            }

            while (_recvQueue.TryTake(out var received))
                _buffersPool.Put(received.Buffer);

            // Keep connection events in order, but don't disconnect the new session.
            while (_disconnectRequests.TryTake(out _)) { }
            while (_disconnectAllRequests.TryTake(out _)) { }
        }

        private void StartIOThread()
        {
            if (_ioThread != null)
                return;

            _ioThread = new Thread(RunIOThread) { IsBackground = true };
            _ioThread.Start();
        }

        public void Tick()
        {
            while (_connectionEvents.TryTake(out var connectionEvent))
            {
                if (connectionEvent.Reason.HasValue)
                    _callbacks.OnDisconnect(connectionEvent.EndPoint, connectionEvent.Reason.Value, connectionEvent.Comment);
                else
                    _callbacks.OnConnect(connectionEvent.EndPoint);
            }
        }

        public bool Receive(ref ReceivedSmartPacket receivedPacket)
        {
            if (_recvQueue.TryTake(out var packet))
            {
                receivedPacket = packet;
                return true;
            }

            return false;
        }

        public void Send(IPEndPoint endPoint, byte[] buffer, int offset, int length, bool reliable, bool putBufferToPool)
        {
            var packet = new SmartPacketToSend();
            packet.EndPoint = endPoint;
            packet.Buffer = buffer;
            packet.Offset = offset;
            packet.Length = length;
            packet.PutBufferToPool = putBufferToPool;
            packet.Reliable = reliable;

            _sendQueue.Add(packet);
        }

        public void Send(byte[] buffer, int offset, int length, bool reliable, bool putBufferToPool)
        {
            IPEndPoint endPoint = _socket.RemoteEndPoint;

            Send(endPoint, buffer, offset, length, reliable, putBufferToPool);
        }

        public void Disconnect(IPEndPoint endPoint = null, string comment = "")
        {
            _disconnectRequests.Add(new ValueTuple<IPEndPoint, string>(endPoint, comment));
        }

        public void DisconnectAll(string comment = "DisconnectAll")
        {
            _disconnectAllRequests.Add(comment);
        }

        public void Close()
        {
            _closing = true;
        }

        private void RunIOThread()
        {
            try
            {
                IOLoop();
            }
            catch (Exception)
            {
                _closing = true;
            }

            lock (_ioLock)
            {
                _socket.Close();
                State = PixocketState.NotConnected;
            }
        }

        private void IOLoop()
        {
            while (!_closing)
            {
                bool active = false;
                lock (_ioLock)
                {
                    _socket.Tick();
                    State = _socket.State;

                    if (_sendQueue.TryTake(out var packetToSend))
                    {
                        active = true;

                        _socket.Send(packetToSend.EndPoint, packetToSend.Buffer, packetToSend.Offset, packetToSend.Length, packetToSend.Reliable);
                        if (packetToSend.PutBufferToPool)
                            _buffersPool.Put(packetToSend.Buffer);
                    }

                    ReceivedSmartPacket receivedPacket = new ReceivedSmartPacket();
                    if (_socket.Receive(ref receivedPacket))
                    {
                        active = true;

                        _recvQueue.Add(receivedPacket);
                    }

                    if (_disconnectRequests.TryTake(out var disconnectRequest))
                    {
                        active = true;
                        _socket.Disconnect(disconnectRequest.Item1, disconnectRequest.Item2);
                    }

                    if (_disconnectAllRequests.TryTake(out var disconnectAllRequest))
                    {
                        active = true;
                        _socket.DisconnectAll(disconnectAllRequest);
                    }
                }

                if (!active)
                    Thread.Sleep(10);
            }
        }

        public override void OnConnect(IPEndPoint endPoint)
        {
            _connectionEvents.Add((endPoint, null, null));
        }

        public override void OnDisconnect(IPEndPoint endPoint, DisconnectReason reason, string comment)
        {
            _connectionEvents.Add((endPoint, reason, comment));
        }
    }
}
