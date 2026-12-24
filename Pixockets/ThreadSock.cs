using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using Pixockets.DebugTools;
using Pixockets.Pools;

namespace Pixockets
{
    public class ThreadSock : SockBase
    {
        public Socket SysSock;

        public override IPEndPoint LocalEndPoint { get { return (IPEndPoint)SysSock.LocalEndPoint; } }
        public override IPEndPoint RemoteEndPoint { get { return _remoteEndPoint; } }

        private Socket CurrentSocket => Volatile.Read(ref SysSock);
        private IPEndPoint _remoteEndPoint;
        private readonly IPEndPoint _receiveEndPoint;

        private readonly CancellationTokenSource _cancel = new CancellationTokenSource();
        private readonly BufferPoolBase _buffersPool;
        private readonly ILogger _logger;
        private readonly Thread _sendThread;
        private readonly ThreadSafeQueue<(Socket Socket, PacketToSend Packet)> _sendQueue =
            new ThreadSafeQueue<(Socket, PacketToSend)>();

        private Thread _receiveThread;
        private readonly ThreadSafeQueue<ReceivedPacket> _recvQueue = new ThreadSafeQueue<ReceivedPacket>();

        private readonly ThreadSafeQueue<SocketException> _excQueue = new ThreadSafeQueue<SocketException>();
        private readonly object _syncObj = new object();

        private const int SendQueueLimit = 10000;
        private const int RecvQueueLimit = 10000;

        public ThreadSock(BufferPoolBase buffersPool, AddressFamily addressFamily, ILogger logger)
        {
            SysSock = new Socket(addressFamily, SocketType.Dgram, ProtocolType.Udp);

            _receiveEndPoint = new IPEndPoint(AnyAddress(addressFamily), 0);
            _buffersPool = buffersPool;
            _logger = logger;
            _sendThread = new Thread(SendLoop);
            _sendThread.IsBackground = true;
            _sendThread.Start();
        }

        public override void Connect(IPAddress address, int port)
        {
            lock (_syncObj)
            {
                if (_cancel.IsCancellationRequested)
                    return;

                var remote = new IPEndPoint(address, port);
                if (SysSock.IsBound)
                {
                    var next = new Socket(SysSock.AddressFamily, SocketType.Dgram, ProtocolType.Udp);
                    try
                    {
                        next.Connect(remote);
                    }
                    catch
                    {
                        next.Dispose();
                        throw;
                    }

                    ReplaceSocket(next);
                }
                else
                {
                    SysSock.Connect(remote);
                }

                _remoteEndPoint = remote;
                StartReceiving();
            }
        }

        public override void Listen(int port)
        {
            lock (_syncObj)
            {
                if (_cancel.IsCancellationRequested)
                    return;

                var local = new IPEndPoint(AnyAddress(SysSock.AddressFamily), port);
                SysSock.Bind(local);
                _remoteEndPoint = local;
                StartReceiving();
            }
        }

        private void ReplaceSocket(Socket next)
        {
            Interlocked.Exchange(ref SysSock, next)?.Dispose();
            while (_recvQueue.TryTake(out var received))
                _buffersPool.Put(received.Buffer);

            while (_sendQueue.TryTake(out var pending))
            {
                if (pending.Packet.PutBufferToPool)
                    _buffersPool.Put(pending.Packet.Buffer);
            }
        }

        private void StartReceiving()
        {
            if (_receiveThread == null)
            {
                _receiveThread = new Thread(ReceiveLoop) { IsBackground = true };
                _receiveThread.Start();
            }
        }

        public override void Send(byte[] buffer, int offset, int length, bool putBufferToPool)
        {
            Send(RemoteEndPoint, buffer, offset, length, putBufferToPool);
        }

        public override void Send(IPEndPoint endPoint, byte[] buffer, int offset, int length, bool putBufferToPool)
        {
            if (_excQueue.TryTake(out var e))
            {
                _logger.Exception(e);
                throw e;
            }

            ValidateLength(length);

            var packet = new PacketToSend();
            packet.EndPoint = endPoint;
            packet.Buffer = buffer;
            packet.Offset = offset;
            packet.Length = length;
            packet.PutBufferToPool = putBufferToPool;

            lock (_syncObj)
            {
                if (SysSock == null)
                {
                    if (putBufferToPool)
                        _buffersPool.Put(buffer);
                    return;
                }

                // Keep the original socket even if Connect runs while the worker is sending.
                _sendQueue.Add((SysSock, packet));
            }

            if (_sendQueue.Count > SendQueueLimit)
            {
                // Trash oldest
                if (_sendQueue.TryTake(out var oldest) && oldest.Packet.PutBufferToPool)
                    _buffersPool.Put(oldest.Packet.Buffer);
            }
        }

        private void SendLoop()
        {
            while (!_cancel.IsCancellationRequested)
            {
                Socket socket = null;
                PacketToSend packet = default;
                try
                {
                    (socket, packet) = _sendQueue.Take(_cancel.Token);
                    if (socket != CurrentSocket)
                        continue;

                    if (!socket.Connected)
                        // This is not working for iOS/MacOS after connect call
                        socket.SendTo(packet.Buffer, packet.Offset, packet.Length, SocketFlags.None, packet.EndPoint);
                    else
                        socket.Send(packet.Buffer, packet.Offset, packet.Length, SocketFlags.None);
                }
                catch (ObjectDisposedException) when (socket != CurrentSocket)
                {
                    // The socket was replaced or closed.
                }
                catch (SocketException se)
                {
                    if (socket == CurrentSocket && !HarmlessErrors.Contains(se.SocketErrorCode))
                    {
                        _excQueue.Add(se);
                        break;
                    }
                }
                catch (OperationCanceledException)
                {
                    // Just quit
                    break;
                }
                finally
                {
                    if (packet.PutBufferToPool)
                        _buffersPool.Put(packet.Buffer);
                }
            }
        }

        private void ReceiveLoop()
        {
            while (!_cancel.IsCancellationRequested)
            {
                // Poll and receive must use the same socket, even during reconnect.
                var socket = CurrentSocket;
                if (socket == null)
                    break;

                var bufferInUse = false;
                byte[] buffer = null;
                EndPoint remoteEP = _receiveEndPoint;
                try
                {
                    if (!socket.Poll(10000, SelectMode.SelectRead))
                        continue;

                    buffer = _buffersPool.Get(MTUSafe);
                    var connected = socket.Connected;
                    var bytesReceived = connected
                        ? socket.Receive(buffer, MTUSafe, SocketFlags.None)
                        : socket.ReceiveFrom(buffer, MTUSafe, SocketFlags.None, ref remoteEP);
                    //ntrf: On windows we will get EMSGSIZE error if message was truncated, but Mono on Unix will fill up the
                    //      whole buffer silently. We detect this case by allowing buffer to be slightly larger, than our typical
                    //      packet, and dropping any packet, that did fill the whole thing.
                    if (bytesReceived > 0 && bytesReceived <= MTU)
                    {
                        var packet = new ReceivedPacket();
                        packet.Buffer = buffer;
                        packet.Offset = 0;
                        packet.Length = bytesReceived;

                        lock (_syncObj)
                        {
                            if (socket != SysSock)
                                continue;

                            // A reconnect can change the peer while Receive is running.
                            packet.EndPoint = connected ? _remoteEndPoint : (IPEndPoint)remoteEP;
                            _recvQueue.Add(packet);
                            bufferInUse = true;
                        }

                        if (_recvQueue.Count > RecvQueueLimit)
                        {
                            // Trash oldest
                            if (_recvQueue.TryTake(out packet))
                                _buffersPool.Put(packet.Buffer);
                        }
                    }
                }
                catch (ObjectDisposedException) when (socket != CurrentSocket)
                {
                    // The socket was replaced or closed.
                }
                catch (SocketException se)
                {
                    if (socket == CurrentSocket && !HarmlessErrors.Contains(se.SocketErrorCode))
                    {
                        _excQueue.Add(se);
                        break;
                    }
                }
                finally
                {
                    if (buffer != null && !bufferInUse)
                        _buffersPool.Put(buffer);
                }
            }
        }

        public override bool Receive(ref ReceivedPacket packet)
        {
            if (_excQueue.TryTake(out var e))
            {
                _logger.Exception(e);
                throw e;
            }

            return _recvQueue.TryTake(out packet);
        }

        public override void Close()
        {
            lock (_syncObj)
            {
                _cancel.Cancel();
                ReplaceSocket(null);
            }

            _sendThread.Join();
            _receiveThread?.Join();
        }
    }
}
