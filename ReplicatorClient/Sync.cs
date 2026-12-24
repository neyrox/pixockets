using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using Pixockets;
using Pixockets.DebugTools;
using Pixockets.Pools;

namespace ReplicatorClient
{
    internal sealed class Sync : SmartReceiverBase
    {
        private readonly ByteBufferPool _bufferPool = new ByteBufferPool();
        private readonly List<Vertex> _others = new List<Vertex>();
        private readonly byte[] _move = new byte[9];
        private SmartSock _socket;
        private int? _myId;

        public Vertex Local { get; } = new Vertex();
        public IReadOnlyList<Vertex> Others => _others;
        public bool Connected => _myId.HasValue;

        public void Start(double maxX, double maxY)
        {
            Local.X = Random.Shared.NextSingle() * (float)maxX;
            Local.Y = Random.Shared.NextSingle() * (float)maxY;
            Local.Red = (byte)Random.Shared.Next(256);
            Local.Green = (byte)Random.Shared.Next(256);
            Local.Blue = (byte)Random.Shared.Next(256);

            var transport = new ThreadSock(_bufferPool, AddressFamily.InterNetwork, new LoggerStub());
            _socket = new SmartSock(_bufferPool, transport, this);
            _socket.Connect(IPAddress.Loopback, 2345);
        }

        public override void OnConnect(IPEndPoint endPoint)
        {
            Console.WriteLine("Connect");
            var init = new byte[12];
            init[0] = 0;
            init[1] = Local.Red;
            init[2] = Local.Green;
            init[3] = Local.Blue;
            BitConverter.TryWriteBytes(init.AsSpan(4), Local.X);
            BitConverter.TryWriteBytes(init.AsSpan(8), Local.Y);
            _socket.Send(init, 0, init.Length, true);
        }

        public void Tick()
        {
            if (Connected)
            {
                _move[0] = 1;
                BitConverter.TryWriteBytes(_move.AsSpan(1), Local.X);
                BitConverter.TryWriteBytes(_move.AsSpan(5), Local.Y);
                _socket.Send(_move, 0, _move.Length, false);
            }

            _socket.Tick();
            var packet = new ReceivedSmartPacket();
            while (_socket.Receive(ref packet))
            {
                OnReceive(packet.Buffer.AsSpan(packet.Offset, packet.Length), packet.InOrder);
                _bufferPool.Put(packet.Buffer);
            }
        }

        private void OnReceive(ReadOnlySpan<byte> packet, bool inOrder)
        {
            if (packet.Length < 5)
                return;

            if (packet[0] == 0)
            {
                _myId = BitConverter.ToInt32(packet.Slice(1));
                return;
            }

            if (packet[0] != 1 || !Connected || !inOrder)
                return;

            // Each snapshot contains all clients: id, RGB, X and Y.
            const int vertexSize = 15;
            int count = BitConverter.ToInt32(packet.Slice(1));
            packet = packet.Slice(5);
            if (count < 0 || count > packet.Length / vertexSize)
                return;

            _others.Clear();
            for (int i = 0; i < count; i++)
            {
                var vertex = packet.Slice(i * vertexSize, vertexSize);
                if (BitConverter.ToInt32(vertex) == _myId)
                    continue;

                _others.Add(new Vertex
                {
                    Red = vertex[4],
                    Green = vertex[5],
                    Blue = vertex[6],
                    X = BitConverter.ToSingle(vertex.Slice(7)),
                    Y = BitConverter.ToSingle(vertex.Slice(11))
                });
            }
        }

        public override void OnDisconnect(IPEndPoint endPoint, DisconnectReason reason, string comment)
        {
            Console.WriteLine("Disconnect");
            _myId = null;
            _others.Clear();
        }

        public void Close()
        {
            if (_socket.State == PixocketState.Connected)
                _socket.Disconnect();

            _socket.Close();
        }
    }
}
