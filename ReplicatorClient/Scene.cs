using Avalonia;
using Avalonia.Controls;
using Avalonia.Input;
using Avalonia.Media;

namespace ReplicatorClient
{
    internal sealed class Scene : Control
    {
        public const int Diameter = 64;
        private const int Radius = Diameter / 2;
        private static readonly Pen Outline = new Pen(Brushes.Black, 3);

        private readonly Sync _sync;
        private IPointer _dragPointer;
        private Vector _dragOffset;

        public Scene(Sync sync)
        {
            _sync = sync;
        }

        public override void Render(DrawingContext context)
        {
            foreach (var vertex in _sync.Others)
            {
                DrawVertex(context, vertex);
            }

            if (_sync.Connected)
            {
                DrawVertex(context, _sync.Local);
            }
        }

        private static void DrawVertex(DrawingContext context, Vertex vertex)
        {
            var fill = new SolidColorBrush(Color.FromRgb(vertex.Red, vertex.Green, vertex.Blue));
            var center = new Point(vertex.X + Radius, vertex.Y + Radius);
            context.DrawEllipse(fill, Outline, center, Radius, Radius);
        }

        protected override void OnPointerPressed(PointerPressedEventArgs e)
        {
            if (!_sync.Connected || _dragPointer != null || !e.GetCurrentPoint(this).Properties.IsLeftButtonPressed)
                return;

            var local = _sync.Local;
            var position = e.GetPosition(this);
            var center = new Point(local.X + Radius, local.Y + Radius);
            Vector offset = position - center;
            if (offset.Length > Radius)
                return;

            _dragPointer = e.Pointer;
            _dragOffset = position - new Point(local.X, local.Y);
            e.Pointer.Capture(this);
        }

        protected override void OnPointerMoved(PointerEventArgs e)
        {
            if (e.Pointer != _dragPointer)
                return;

            var position = e.GetPosition(this) - _dragOffset;
            _sync.Local.X = (float)position.X;
            _sync.Local.Y = (float)position.Y;
            InvalidateVisual();
        }

        protected override void OnPointerReleased(PointerReleasedEventArgs e)
        {
            if (e.Pointer == _dragPointer)
                e.Pointer.Capture(null);
        }

        protected override void OnPointerCaptureLost(PointerCaptureLostEventArgs e)
        {
            if (e.Pointer == _dragPointer)
                _dragPointer = null;
        }
    }
}
