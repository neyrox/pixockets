using System;
using Avalonia;
using Avalonia.Controls;
using Avalonia.Controls.ApplicationLifetimes;
using Avalonia.Media;
using Avalonia.Themes.Simple;
using Avalonia.Threading;

namespace ReplicatorClient
{
    public class App : Application
    {
        [STAThread]
        public static void Main(string[] args)
        {
            AppBuilder.Configure<App>()
                .UsePlatformDetect()
                .StartWithClassicDesktopLifetime(args);
        }

        public override void Initialize()
        {
            Styles.Add(new SimpleTheme());
        }

        public override void OnFrameworkInitializationCompleted()
        {
            if (ApplicationLifetime is IClassicDesktopStyleApplicationLifetime desktop)
            {
                var sync = new Sync();
                var scene = new Scene(sync);
                var window = new Window
                {
                    Title = "Replicator",
                    Width = 525,
                    Height = 350,
                    Background = new SolidColorBrush(Color.FromRgb(45, 45, 48)),
                    Content = scene
                };

                // Process network updates and dragging on the same thread.
                var timer = new DispatcherTimer { Interval = TimeSpan.FromMilliseconds(100) };
                timer.Tick += (_, _) =>
                {
                    sync.Tick();
                    scene.InvalidateVisual();
                };
                window.Opened += (_, _) =>
                {
                    sync.Start(window.ClientSize.Width - Scene.Diameter, window.ClientSize.Height - Scene.Diameter);
                    timer.Start();
                };
                window.Closed += (_, _) =>
                {
                    timer.Stop();
                    sync.Close();
                };
                desktop.MainWindow = window;
            }

            base.OnFrameworkInitializationCompleted();
        }
    }
}
