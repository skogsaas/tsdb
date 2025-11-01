using Insite.Tsdb.Ingester.Models;
using System.Diagnostics;

namespace Insite.Tsdb.Ingester.Mock;

public class MockEventHubListenerService : IEventHubListenerService
{
    private readonly int _partitions;
    private readonly int _series;
    private readonly TimeSpan _interval;
    private readonly Tuple<TimeSpan, double>[] _weights;

    private readonly CancellationTokenSource _stoppingSource;

    private IEventHandler? _eventHandler;
    private Task? _work;

    public MockEventHubListenerService(int partitions, int series, TimeSpan interval, Tuple<TimeSpan, double>[] weights)
    {
        _partitions = partitions;
        _series = series;
        _interval = interval;
        _weights = weights;

        _stoppingSource = new CancellationTokenSource();
    }

    public Task StartAsync(IEventHandler eventHandler, CancellationToken cancellationToken)
    {
        _eventHandler = eventHandler;

        var tasks = Enumerable
            .Range(0, _partitions)
            .Select(partitionId => SimulatePartitionAsync(partitionId.ToString(), _stoppingSource.Token))
            .ToList();

        _work = Task.WhenAll(tasks);

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        _stoppingSource.Cancel();
        return _work!;
    }

    private async Task SimulatePartitionAsync(string partitionId, CancellationToken stoppingToken)
    {
        await Task.Delay((int)(Random.Shared.NextDouble() * 10_000), stoppingToken);

        Console.WriteLine("Starting partition {0}", partitionId);

        var stopwatch = Stopwatch.StartNew();
        var lastCheckpoint = DateTimeOffset.UtcNow;

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                stopwatch.Restart();
                var measurements = new List<MeasurementData>();

                var seriesId = 1;

                foreach(var weight in _weights)
                {
                    var span = (int)weight.Item1.TotalMilliseconds;
                    var num = (int)(_series * weight.Item2);
                    var interval = span / num;

                    var now = DateTimeOffset.UtcNow;

                    foreach (var i in Enumerable.Range(0, num))
                    {
                        var measurement = new MeasurementData
                        {
                            TimeSeriesId = seriesId++,
                            Value = 1234.5678,
                            Timestamp = (now - TimeSpan.FromMilliseconds(i * interval)).ToUnixTimeMilliseconds()
                        };

                        measurements.Add(measurement);
                    }
                }

                await _eventHandler!.PostAsync(partitionId, measurements, stoppingToken);

                var delay = _interval - stopwatch.Elapsed;

                if (delay.Milliseconds > 0)
                {
                    await Task.Delay(delay, stoppingToken);
                }
            }
        }
        catch(TaskCanceledException)
        {
            
        }
    }
}
