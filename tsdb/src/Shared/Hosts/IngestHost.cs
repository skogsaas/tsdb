using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Shared;
using Shared.Partitions;
using Shared.Extensions;
using Shared.Settings;
using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using System.Runtime.CompilerServices;

namespace Insite.Tsdb.Shared.Hosts;

public class IngestHost<T> : BackgroundService, IWriteService<T> //, IQueryService<T>
{
    private readonly IContainer _walContainer;
    private readonly IContainer _wblContainer;
    private readonly IContainer _ltsContainer;
    private readonly IPartitionFactory<T> _factory;
    
    private readonly IResolver<T> _resolver;
    
    private readonly PartitioningSettings _partitioningSettings;
    private readonly ILogger _logger;

    private readonly string _instanceId;

    private readonly Func<DateTimeOffset, TimeWindow> _ingestWindow;
    private readonly Func<DateTimeOffset, string> _ingestId;

    private List<StreamingPartition<T>> _walPartitions = new();
    private Dictionary<string, StreamingPartition<T>> _walPartitionsDict = new();
    private StreamingPartition<T> _wblPartition;

    private readonly Channel<StreamingPartition<T>> _walTransfers = Channel.CreateUnbounded<StreamingPartition<T>>();
    private readonly Channel<StreamingPartition<T>> _wblTransfers = Channel.CreateUnbounded<StreamingPartition<T>>();

    private readonly TaskCompletionSource _ready = new();
    private readonly IngestionSettings _ingestionSettings;

    private record AgePoint(
        DateTimeOffset Timestamp, 
        string PartitionSize,
        Func<DateTimeOffset, TimeWindow> GetWindow,
        Func<DateTimeOffset, string> GetId);

    public IngestHost(
        [FromKeyedServices("wal")] IContainer walContainer,
        [FromKeyedServices("wbl")] IContainer wblContainer,
        [FromKeyedServices("lts")] IContainer ltsContainer,
        [FromKeyedServices("lts")] IPartitionFactory<T> factory,
        IResolver<T> resolver,
        IOptions<PartitioningSettings> partitioningOptions,
        IOptions<IngestionSettings> ingestionOptions,
        ILogger<IngestHost<T>> logger)
    {
        _walContainer = walContainer;
        _wblContainer = wblContainer;
        _ltsContainer = ltsContainer;
        _factory = factory;
        _resolver = resolver;
        _partitioningSettings = partitioningOptions.Value;
        _ingestionSettings = ingestionOptions.Value;
        _logger = logger;

        // Use a unique ID from the current instance to avoid conflicts
        _instanceId = Guid.NewGuid().ToString().Substring(0, 4);

        _ingestWindow = PartitionUtils.GetWindowFunc(_partitioningSettings.Windows.First().PartitionSize);
        _ingestId = PartitionUtils.GetIdFunc(_partitioningSettings.Windows.First().PartitionSize);
    }

    public async Task WriteAsync(IEnumerable<T> entities, CancellationToken cancellationToken = default)
    {
        // Wait until the host is ready to accept writes.
        await _ready.Task;

        await Parallel.ForEachAsync(
            entities,
            new ParallelOptions { MaxDegreeOfParallelism = 4 },
            WriteAsync);
    }

    private async ValueTask WriteAsync(T entity, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                var partitionId = _ingestId(_resolver.ResolveTimestamp(entity));
                
                // Get the partition from the dictionary, or use the write-behind partition if it doesn't exist.
                var partition = _walPartitionsDict.GetValueOrDefault(partitionId, _wblPartition);
                
                var shardId = _resolver.ResolveShard(entity) % partition.Shards.Count;
                var shard = partition.Shards[shardId];
                    
                await shard.WriteAsync(entity, cancellationToken);

                // Break out of the loop if we successfully wrote to the partition.
                break;
            }
            catch (ChannelClosedException ex)
            {
                _logger.LogWarning("Channel closed during write to partition");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to write entity to partition");
            }
        }
    }

    public async IAsyncEnumerable<T> QueryAsync(
        int shardKey,
        DateTimeOffset? startAt,
        DateTimeOffset? endAt,
        Func<T, DateTimeOffset> timestampSelector,
        Func<T, int> shardSelector,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        // Find all write-ahead partitions that should be scanned based on startAt and endAt.
        var partitions = _walPartitions
            .Where(partition =>
                (!startAt.HasValue || startAt.Value <= partition.Window.EndTime) &&
                (!endAt.HasValue || endAt.Value >= partition.Window.StartTime))
            .ToList();

        // Scan the write-behind partition only if the startAt or endAt is outside the write-ahead partitions scope.
        var scopeStartAt = _walPartitions.First().Window.StartTime;
        var scopeEndAt = _walPartitions.Last().Window.EndTime;

        if(!startAt.HasValue || startAt.Value < scopeStartAt ||
            !endAt.HasValue || endAt.Value > scopeEndAt)
        {
            partitions.Add(_wblPartition);
        }

        // Scan all partitions in parallel, and return the results as a single async enumerable.
        foreach(var partition in partitions)
        {
            var shardId = shardKey % partition.Shards.Count;
            var shard = partition.Shards[shardId];

            await foreach(var entity in shard.ReadAsync(cancellationToken))
            {
                var timestamp = timestampSelector(entity);

                if ((!startAt.HasValue || startAt.Value <= timestamp) &&
                    (!endAt.HasValue || endAt.Value >= timestamp))
                {
                    yield return entity;
                }
            }
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        /* [ 1 ] [ 2 ] [ 3 ] */
        /*          ^        */
        /*         now       */

        // This service should always keep three write-ahead partitions locally. The current partition,
        // the previous, and the next. We expect measurements to mostly arrive within a partition-size
        // window. 

        // Get or create the "current", "previous", and "next" partitions.
        await InitializeWalPartitionsAsync(stoppingToken);
        await InitializeWblPartitionsAsync(stoppingToken);

        // We are now ready to accept external interactions.
        _ready.SetResult();

        // Start a loop that will create new partitions when the next partition becomes the current partition.
        var createWalTask = CreateWalPartitionsAsync(stoppingToken);
        var createWblTask = CreateWblPartitionsAsync(stoppingToken);

        // Start a loop that will transfer partition to long-term storage when they have expired.
        var transferWalTask = TransferWalPartitionsAsync(stoppingToken);
        var transferWblTask = TransferWblPartitionsAsync(stoppingToken);

        await Task.WhenAll(createWalTask, createWblTask, transferWalTask, transferWblTask);
    }

    private async Task CreateWalPartitionsAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var last = _walPartitions.Last();

            // If the current time is within the last partition, we need to create a new partition.
            if (last.Window.StartTime < DateTimeOffset.UtcNow)
            {
                var nextWindow = _ingestWindow(last.Window.EndTime.AddSeconds(1));
                var next = await CreateWalPartitionAsync(nextWindow, stoppingToken);

                // Find all expired partitions, and transfer them to long-term storage.
                var currentWindow = _ingestWindow(DateTimeOffset.UtcNow);
                var previousWindow = _ingestWindow(currentWindow.StartTime.Subtract(TimeSpan.FromSeconds(1)));

                var expired = _walPartitions
                    .Where(p => p.Window.StartTime < previousWindow.StartTime)
                    .ToList();

                var walPartitions = _walPartitions
                    .Where(p => p.Window.StartTime >= previousWindow.StartTime)
                    .ToList();

                walPartitions.Add(new StreamingPartition<T>(next, _ingestionSettings.ChannelCapacity));

                _walPartitions = walPartitions;
                _walPartitionsDict = _walPartitions.ToDictionary(p => p.Id);

                foreach(var partition in expired)
                {
                    await _walTransfers.Writer.WriteAsync(partition, stoppingToken);
                }
            }

            // Calculate how long it is until we need to create a new partition.
            var delay = _walPartitions.Last().Window.StartTime - DateTimeOffset.UtcNow;

            if(delay.TotalMilliseconds > 0)
            {
                await Task.Delay(delay, stoppingToken);
            }
        }
    }

    private async Task CreateWblPartitionsAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            // If the current time is within the last partition, we need to create a new partition.
            if (_wblPartition.Window.EndTime > DateTimeOffset.UtcNow)
            {
                var nextWindow = _ingestWindow(_wblPartition.Window.EndTime.AddSeconds(1));
                var next = await CreateWblPartitionAsync(nextWindow, stoppingToken);

                var previous = _wblPartition;
                _wblPartition = new StreamingPartition<T>(next, _ingestionSettings.ChannelCapacity);

                await _wblTransfers.Writer.WriteAsync(previous, stoppingToken);
            }

            // Calculate how long it is until we need to create a new partition.
            var delay = _wblPartition.Window.EndTime - DateTimeOffset.UtcNow;

            if (delay.TotalMilliseconds > 0)
            {
                await Task.Delay(delay, stoppingToken);
            }
        }
    }

    private async Task TransferWalPartitionsAsync(CancellationToken cancellationToken)
    {
        await foreach (var partition in _walTransfers.Reader.ReadAllAsync(cancellationToken))
        {
            await TransferWalPartitionAsync(partition, cancellationToken);
        }
    }

    private async Task TransferWblPartitionsAsync(CancellationToken cancellationToken)
    {
        await foreach (var partition in _wblTransfers.Reader.ReadAllAsync(cancellationToken))
        {
            await TransferWblPartitionAsync(partition, cancellationToken);
        }
    }

    private async Task TransferWalPartitionAsync(StreamingPartition<T> partition, CancellationToken cancellationToken)
    {
        try
        {
            var partitionId = _ingestId(partition.Window.StartTime);

            // Append the instance ID to the partition ID to avoid conflicts.
            var ltsId = partitionId + _instanceId;

            var ltsMetadata = new PartitionMetadata
            {
                Id = ltsId,
                StartTime = partition.Window.StartTime,
                EndTime = partition.Window.EndTime,
                Shards = Enumerable
                    .Range(0, _partitioningSettings.Shards)
                    .Select(i => new ShardMetadata { Id = i })
                    .ToList()
            };

            _logger.LogInformation($"Transferring partition: {partition.Window.StartTime:O} --> {partition.Window.EndTime:O}");

            // Complete all shard streams in order to ensure nobody is writing to the shards.
            await partition.CompleteAsync(cancellationToken);

            // Read all values from the partition, and sort them into the correct shard.
            var ltsPartition = await _factory.CreateAsync(_ltsContainer, ltsMetadata, cancellationToken);
            
            // Copy all shards from the write-ahead partition to the long-term storage partition.
            for(int shardId = 0; shardId < _partitioningSettings.Shards; shardId++)
            {
                var ltsShard = ltsPartition.Shards[shardId];
                var partitionShard = partition.Shards[shardId];
                
                await partitionShard.Blob.CopyToAsync(ltsShard.Blob, cancellationToken);
            }

            // Write the metadata to the long-term storage partition.
            await ltsPartition.WriteMetadataAsync(cancellationToken);

            // Delete the partition.
            await partition.Partition.DeleteAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to transfer write-ahead partition: {PartitionId}", partition.Id);
        }
    }

    private async Task TransferWblPartitionAsync(StreamingPartition<T> partition, CancellationToken cancellationToken)
    {
        // Read all measurements from the write-behind partition. For each one; resolve what the correct
        // long-term storage partition is, and create a partition for it. When all measurements have been read,
        // write metadata for the partition. These partitions will be compressed by the compressor service
        // later.

        try
        {
            // Append all partitions with the original WBL partition ID and the instance ID to avoid conflicts when
            // this transferred to long term storage.
            var uniqueId = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
            var wblId = uniqueId + "_" + _instanceId;

            var ages = GetAges();
            var ltsPartitions = new Dictionary<string, StreamingPartition<T>>();

            // Complete all shard streams in order to ensure nobody is writing to the shards.
            await partition.CompleteAsync(cancellationToken);

            foreach (var shard in partition.Shards)
            {
                await foreach (var entity in shard.ReadAsync(cancellationToken))
                {
                    var timestamp = _resolver.ResolveTimestamp(entity);
                    var age = ages.Last(age => age.Timestamp <= timestamp);
                    var partitionId = age.GetId(timestamp);

                    if (!ltsPartitions.TryGetValue(partitionId, out var ltsPartition))
                    {
                        var window = age.GetWindow(timestamp);

                        var ltsMetadata = new PartitionMetadata
                        {
                            Id = partitionId + "_wbl_" + wblId,
                            StartTime = window.StartTime,
                            EndTime = window.EndTime,
                            Shards = Enumerable
                                .Range(0, _partitioningSettings.Shards)
                                .Select(i => new ShardMetadata { Id = i })
                                .ToList()
                        };

                        var lts = await _factory.CreateAsync(_ltsContainer, ltsMetadata, cancellationToken);
                        ltsPartition = new StreamingPartition<T>(lts, _ingestionSettings.ChannelCapacity);
                        ltsPartitions.Add(partitionId, ltsPartition);
                    }

                    var shardKey = _resolver.ResolveShard(entity);
                    await ltsPartition.Shards[shardKey % ltsPartition.Shards.Count].WriteAsync(entity, cancellationToken);
                }
            }

            // Complete all partitions
            await Task.WhenAll(ltsPartitions.Values.Select(ltsPartition => ltsPartition.CompleteAsync(cancellationToken)));

            // Write metadata for all partitions, making it discoverable by the compressor and other services.
            foreach (var ltsPartition in ltsPartitions.Values)
            {
                await ltsPartition.Partition.WriteMetadataAsync(cancellationToken);
            }

            // Delete the original write-behind partition.
            await partition.Partition.DeleteAsync(cancellationToken);
        }
        catch(Exception ex)
        {
            _logger.LogError(ex, "Failed to transfer write-back partition: {PartitionId}", partition.Id);
        }
    }

    private async Task InitializeWalPartitionsAsync(CancellationToken cancellationToken)
    {
        // Find all existing write-ahead partitions.
        var partitionMetadatas = await _wblContainer.ListPartitionsAsync(cancellationToken);
        var partitions = await Task.WhenAll(partitionMetadatas.Select(metadata => CreateWalPartitionAsync(metadata, cancellationToken)));

        var currentWindow = _ingestWindow(DateTimeOffset.UtcNow);
        var previousWindow = _ingestWindow(currentWindow.StartTime.Subtract(TimeSpan.FromSeconds(1)));
        var nextWindow = _ingestWindow(currentWindow.EndTime.Add(TimeSpan.FromSeconds(1)));

        var current = partitions.FirstOrDefault(partition => partition.Window == currentWindow);
        var previous = partitions.FirstOrDefault(partition => partition.Window == previousWindow);
        var next = partitions.FirstOrDefault(partition => partition.Window == nextWindow);

        if (current == null)
        {
            current = await CreateWalPartitionAsync(currentWindow, cancellationToken);
        }

        if (previous == null)
        {
            previous = await CreateWalPartitionAsync(previousWindow, cancellationToken);
        }

        if (next == null)
        {
            next = await CreateWalPartitionAsync(nextWindow, cancellationToken);
        }

        // Prepend all expired partitions to the queue. These will be transferred to long-term storage in 
        // a different task.
        var expired = partitions
            .Where(partition => partition.Window.StartTime < previousWindow.StartTime)
            .OrderBy(partition => partition.Window.StartTime);

        foreach (var partition in expired)
        {
            await _walTransfers.Writer.WriteAsync(new StreamingPartition<T>(partition, _ingestionSettings.ChannelCapacity), cancellationToken);
        }

        // Append active partitions to the queue.
        _walPartitions.Add(new StreamingPartition<T>(previous, _ingestionSettings.ChannelCapacity));
        _walPartitions.Add(new StreamingPartition<T>(current, _ingestionSettings.ChannelCapacity));
        _walPartitions.Add(new StreamingPartition<T>(next, _ingestionSettings.ChannelCapacity));
        
        _walPartitionsDict = _walPartitions.ToDictionary(p => p.Id);
    }

    private async Task InitializeWblPartitionsAsync(CancellationToken cancellationToken)
    {
        var currentWindow = _ingestWindow(DateTimeOffset.UtcNow);
        var nextWindow = _ingestWindow(currentWindow.EndTime.Add(TimeSpan.FromSeconds(1)));

        // Find existing write-behind partition.
        var partitionMetadatas = await _wblContainer.ListPartitionsAsync(cancellationToken);
        var partitions = await Task.WhenAll(partitionMetadatas.Select(metadata => CreateWblPartitionAsync(metadata, cancellationToken)));

        // Write-behind partition uses ingestion-time as the partition window. This means that we don't
        // need a "previous" partition, as this should be transferred to long-term storage as soon as possible.
        // The "next" partition should be created to be prepared for the point in time when this is the "current"
        // partition.

        var current = partitions.FirstOrDefault(partition => partition.Window == currentWindow);

        if (current == null)
        {
            current = await CreateWblPartitionAsync(currentWindow, cancellationToken);
        }

        var expired = partitions
            .Where(partition => partition.Window.StartTime < currentWindow.StartTime)
            .OrderBy(partition => partition.Window.StartTime);

        foreach (var partition in expired)
        {
            await _wblTransfers.Writer.WriteAsync(new StreamingPartition<T>(partition, _ingestionSettings.ChannelCapacity), cancellationToken);
        }

        _wblPartition = new StreamingPartition<T>(current, _ingestionSettings.ChannelCapacity);
    }

    private async Task<IPartition<T>> CreateWalPartitionAsync(TimeWindow window, CancellationToken cancellationToken)
    {
        var partitionId = _ingestId(window.StartTime);

        var metadata = new PartitionMetadata
        {
            Id = partitionId,
            StartTime = window.StartTime,
            EndTime = window.EndTime,
            Shards = Enumerable
                .Range(0, _partitioningSettings.Shards)
                .Select(i => new ShardMetadata { Id = i })
                .ToList()
        };

        var partition = await _factory.CreateAsync(_walContainer, metadata, cancellationToken);
        await partition.WriteMetadataAsync(cancellationToken);

        _logger.LogInformation($"Created Write-Ahead partition: {window.StartTime:O} --> {window.EndTime:O}");

        return partition;
    }

    private async Task<IPartition<T>> CreateWblPartitionAsync(TimeWindow window, CancellationToken cancellationToken)
    {
        var partitionId = _ingestId(window.StartTime);

        var metadata = new PartitionMetadata
        {
            Id = partitionId,
            StartTime = window.StartTime,
            EndTime = window.EndTime,
            Shards = Enumerable
                .Range(0, _partitioningSettings.Shards)
                .Select(i => new ShardMetadata { Id = i })
                .ToList()
        };

        var partition = await _factory.CreateAsync(_wblContainer, metadata, cancellationToken);
        await partition.WriteMetadataAsync(cancellationToken);

        _logger.LogInformation($"Created Write-Behind partition: {window.StartTime:O} --> {window.EndTime:O}");

        return partition;
    }

    private IList<AgePoint> GetAges()
    {
        /*
        Let's assume our settings contain the following windows:
        - Age: 1d, PartitionSize: 1d
        - Age: 1M, PartitionSize: 1M

        We need to calculate which age-window the provided window is within.
        The example settings above would result in all partitions younger than 1 day to be compressed into 1h partitions.
        When the partition is older than 1 month, it should be compressed into 1 month partitions. But as we don't want 
        to read, write and compress the latest month partition every day. We should wait until a full 1 month period
        can be compressed at once.

        Example: 
        If the current month is august, we should wait until september 1. before compressing july into
        a single month partition.

         */

        var utcNow = DateTimeOffset.UtcNow;

        return _partitioningSettings.Windows
            .Select(setting =>
            {
                if(string.IsNullOrWhiteSpace(setting.Age))
                {
                    return new AgePoint(
                        DateTimeOffset.MaxValue, 
                        setting.PartitionSize,
                        PartitionUtils.GetWindowFunc(setting.PartitionSize),
                        PartitionUtils.GetIdFunc(setting.PartitionSize));
                }

                // By calculating the current window based on this age, and the previous window. We can determine
                // that all partitions within this time frame should not be compressed
                var ageWindowFunc = PartitionUtils.GetWindowFunc(setting.Age);

                var currentWindow = ageWindowFunc(utcNow);
                var previousWindow = ageWindowFunc(currentWindow.StartTime.AddSeconds(-1));

                // All partitions that are older than the previous window, should be compressed into the provided partition
                // size
                return new AgePoint(
                    previousWindow.StartTime, 
                    setting.PartitionSize,
                    PartitionUtils.GetWindowFunc(setting.PartitionSize),
                    PartitionUtils.GetIdFunc(setting.PartitionSize));
            })
            .ToList();
    }
}
