using System.Diagnostics;
using Insite.Tsdb.Ingester.Mock;
using System.Diagnostics.Metrics;
using Insite.Tsdb.Ingester.Models;
using Shared.Extensions;
using Shared.Partitions;
using Shared;
using Insite.Tsdb.Ingester.Services;

namespace Ingester.Hosts;

public class EventHubHost : IEventHandler, IHostedService
{
    private readonly IEventHubListenerService _eventHubListener;
    private readonly IWriteService<MeasurementData> _partitionService;
    private readonly IResolver<MeasurementData> _shardResolver;
    private readonly ILogger<EventHubHost> _logger;

    private readonly CancellationTokenSource _stoppingTokenSource;

    private readonly ActivitySource _activitySource = new("Insite.Tsdb.Ingester.Hosts.EventHubHost");
    private readonly Meter _meter;
    private readonly ObservableCounter<long> _readMetric;
    private readonly ObservableCounter<long> _writeMetric;
    private readonly ObservableCounter<long> _cacheMetric;

    private long _read = 0;
    private long _written = 0;
    private long _cache = 0;

    public EventHubHost(
        IEventHubListenerService listenerService,
        IWriteService<MeasurementData> partitionService,
        IResolver<MeasurementData> shardResolver,
        ILogger<EventHubHost> logger)
    {
        _eventHubListener = listenerService;
        _partitionService = partitionService;
        _shardResolver = shardResolver; 
        _logger = logger;

        _meter = new Meter("Insite.Tsdb.Ingester");
        _readMetric = _meter.CreateObservableCounter(name: "tsdb_read_total", () => _read, description: "Measurement read", unit: "count");

        _stoppingTokenSource = new CancellationTokenSource();
    }

    public Task StartAsync(CancellationToken cancellationToken) => _eventHubListener.StartAsync(this, cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => _eventHubListener.StopAsync(cancellationToken);

    public async Task PostAsync(string partitionId, IList<MeasurementData> measurements, CancellationToken cancellationToken)
    {
        await _partitionService.WriteAsync(measurements, cancellationToken);

        _read += measurements.Count;
    }
}