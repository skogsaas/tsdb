using Azure.Messaging.EventHubs;
using Insite.Tsdb.Ingester.Models;

namespace Insite.Tsdb.Ingester.Mock;

public interface IEventHubListenerService
{
    Task StartAsync(IEventHandler eventHandler, CancellationToken cancellationToken);
    Task StopAsync(CancellationToken cancellationToken);
}

public interface IEventHandler
{
    Task PostAsync(string partitionId, IList<MeasurementData> measurements, CancellationToken cancellationToken = default) => Task.CompletedTask;
}