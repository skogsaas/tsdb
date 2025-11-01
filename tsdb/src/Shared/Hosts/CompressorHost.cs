using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Shared.Partitions;
using Shared.Extensions;
using Shared.Settings;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace Shared.Hosts;

public class CompressorHost<T> : BackgroundService
{
    private readonly IContainer _ltsContainer;
    private readonly IContainer _cacheContainer;
    private readonly IPartitionFactory<T> _partitionFactory;
    private readonly IResolver<T> _shardResolver;
    private readonly PartitioningSettings _settings;
    private readonly ILogger<CompressorHost<T>> _logger;

    private record AgePoint(DateTimeOffset Timestamp, string PartitionSize);

    private record CompressionWindow : TimeWindow
    {
        public string PartitionSize { get; init; }
    }

        public CompressorHost(
            [FromKeyedServices("lts")] IContainer ltsContainer,
            [FromKeyedServices("cache")] IContainer cacheContainer,
            [FromKeyedServices("lts")] IPartitionFactory<T> partitionFactory,
            IResolver<T> shardResolver,
            IOptions<PartitioningSettings> options,
            ILogger<CompressorHost<T>> logger)
        {
            _ltsContainer = ltsContainer;
            _cacheContainer = cacheContainer;
            _partitionFactory = partitionFactory;
            _shardResolver = shardResolver;
            _settings = options.Value;
            _logger = logger;
        }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            await ProcessAsync(stoppingToken);
            await Task.Delay(TimeSpan.FromMinutes(1), stoppingToken);
        }
    }

    private async Task ProcessAsync(CancellationToken cancellationToken)
    {
        // Get list of all compression age points and their partition sizes.
        var ages = GetAges();

        // Find all metadata blobs
        var partitions = await _ltsContainer.ListPartitionsAsync(cancellationToken);

        // Find all partitions that should be compressed
        var compressionGroups = partitions
            /* 
            Group partitions by at which age point they are, and what partition size they should be compressed into.
            This will result in a list of partitions that already are at the correct partition size, and some partitions
            that might need to be compressed into a larger partition size.
             */
            .GroupBy(partition => ages.LastOrDefault(age => partition.EndTime < age.Timestamp))
            /*
            Filter all partitions that is within the "initial" age, before any compression is applied.
             */
            .Where(group => group.Key != null)
            /*
            Within each age group, we need to group partitions by the actual time window they will be compressed 
            into. This will result in a list of partitions that should be compressed into the same partition.
             */
            .SelectMany(ageGroup => ageGroup
                .GroupBy(partition =>
                {
                    var window = PartitionUtils.GetWindow(ageGroup.Key!.PartitionSize, partition.StartTime);

                    return new CompressionWindow
                    {
                        StartTime = window.StartTime,
                        EndTime = window.EndTime,
                        PartitionSize = ageGroup.Key!.PartitionSize
                    };
                }
            ))
            /*
            Groups with a single partition can be ignored, as there will be no effect of compressing.
             */
            .Where(compressionGroup => compressionGroup.Count() > 1)
            .ToList();

        foreach (var group in compressionGroups)
        {
            await CompressPartitionsAsync(group.ToList(), group.Key, cancellationToken);
        }
    }

    private async Task CompressPartitionsAsync(IList<PartitionMetadata> partitions, CompressionWindow window, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Compressing '{partitions.Count}' partitions between '{window.StartTime}' and '{window.EndTime}'");

        var splitId = Guid.NewGuid().ToString();

        // Create a partition to read each shard into
        var splitMetadata = new PartitionMetadata
        {
            Id = splitId,
            StartTime = window.StartTime,
            EndTime = window.EndTime,
            Shards = Enumerable
                .Range(0, _settings.Shards * _settings.CompressionSplitRatio)
                .Select(i => new ShardMetadata { Id = i })
                .ToList()
        };
        var splitPartition = await _partitionFactory.CreateAsync(_cacheContainer, splitMetadata, cancellationToken);
        var splitStream = new StreamingPartition<T>(splitPartition, capacity: 10_000);

        // Download all shards into the local partition
        await SplitAsync(partitions, splitStream, cancellationToken);

        // Create the compressed partition id.
        // NOTE: This might be the same ID as one of the original partitions, but that is fine. The compressed
        // shards will first be written to long-term storage, before the metadata is overwritten. Resulting in
        // no downtime for any consumers of the partition.
        var compressedId = PartitionUtils.GetId(window.PartitionSize, window.StartTime);

        // Create a unique id for this compression instance
        var uniqueId = Guid.NewGuid().ToString().Substring(0, 4);

        var compressMetadata = new PartitionMetadata
        {
            Id = compressedId + "_" + uniqueId,
            StartTime = window.StartTime,
            EndTime = window.EndTime,
            Shards = Enumerable
                .Range(0, _settings.Shards)
                .Select(i => new ShardMetadata { Id = i })
                .ToList()
        };
        var compressPartition = await _partitionFactory.CreateAsync(_ltsContainer, compressMetadata, cancellationToken);
        var compressStream = new StreamingPartition<T>(compressPartition, capacity: 10_000);

        // Read from the split partition, and write to the compress partition.
        int[] shardCounts = await CompressAsync(compressStream, splitPartition, cancellationToken);

        // Delete the split partition now that all data is read.
        await splitPartition.DeleteAsync(cancellationToken);

        // Write metadata for the compressed partition to long-term storage.
        await compressPartition.WriteMetadataAsync(cancellationToken);

        // Delete the original uncompressed partitions from long-term storage.
        foreach (var partition in partitions)
        {
            var p = await _partitionFactory.CreateAsync(_ltsContainer, partition, cancellationToken);
            await p.DeleteAsync(cancellationToken);
        }
    }

    private async Task<int[]> CompressAsync(StreamingPartition<T> compressPartition, IPartition<T> splitPartition, CancellationToken cancellationToken)
    {
        var splitRatio = _settings.CompressionSplitRatio;
        
        // Keep track of how many items are written to each shard
        var counts = new int[compressPartition.Shards.Count];

        // Read all values from the split partition, and write them to the compress partition
        foreach(var splitShard in splitPartition.Shards)
        {
            // All entities in the same split shard will be written to the same compress shard.
            var shardId = splitShard.Id / splitRatio;
            var compressShard = compressPartition.Shards[shardId];
            
            // Read all values from the split shard into the compress shard
            await foreach (var entity in splitShard.ReadAsync(cancellationToken))
            {
                await compressShard.WriteAsync(entity, cancellationToken);
                counts[shardId]++;
            }
        }

        await compressPartition.CompleteAsync(cancellationToken);

        return counts;
    }

    private async Task SplitAsync(IList<PartitionMetadata> partitions, StreamingPartition<T> splitPartition, CancellationToken cancellationToken)
    {
        var shards = _settings.Shards;
        var splitRatio = _settings.CompressionSplitRatio;
        
        // Read all values from the partition, and sort them into the correct shard.
        foreach (var metadata in partitions)
        {
            var ltsPartition = await _partitionFactory.CreateAsync(_ltsContainer, metadata, cancellationToken);
            var cachePartition = await _partitionFactory.CreateAsync(_cacheContainer, metadata, cancellationToken);

            Console.WriteLine($"Downloading '{metadata.Id}' for compression with '{ltsPartition.Shards.Sum(s => s.Count)}' measurements.");

            foreach (var ltsShard in ltsPartition.Shards)
            {
                var cacheShard = cachePartition.Shards.First(s => s.Id == ltsShard.Id);

                // Copy the shard to the local cache before reading it
                await ltsShard.Blob.CopyToAsync(cacheShard.Blob, cancellationToken);
                
                try
                {
                    // Read all values from the cached shard into the split partition
                    await foreach (var entity in cacheShard.ReadAsync(cancellationToken))
                    {
                        // Determine which shard the entity should be written to in the split partition. By using the 
                        // LTS shard ID as an offset, all split shards will be in order.
                        // Example:
                        // 2 shards
                        // Split ratio 4
                        // Shards 0-4 equals original shard 0
                        // Shards 4-8 equals original shard 1
                        
                        var shardKey = _shardResolver.ResolveShard(entity);
                        var shardId = ltsShard.Id * splitRatio + (shardKey % splitRatio);

                        await splitPartition.Shards[shardId].WriteAsync(entity, cancellationToken);
                    }
                }
                catch(Exception ex)
                {
                    _logger.LogError(ex, $"Error reading shard '{cacheShard.Id}' from partition '{ltsPartition.Id}'");
                }

                // Delete the cached shard to save cache space in the process
                await cacheShard.DeleteAsync(cancellationToken);
            }

            await cachePartition.DeleteAsync(cancellationToken);
        }

        // Wait for the write tasks to complete
        await splitPartition.CompleteAsync(cancellationToken);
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

        return _settings.Windows
            .Select(setting =>
            {
                if (string.IsNullOrWhiteSpace(setting.Age))
                {
                    return new AgePoint(DateTimeOffset.MaxValue, setting.PartitionSize);
                }

                // By calculating the current window based on this age, and the previous window. We can determine
                // that all partitions within this time frame should not be compressed
                var currentWindow = PartitionUtils.GetWindow(setting.Age, utcNow);
                var previousWindow = PartitionUtils.GetWindow(setting.Age, currentWindow.StartTime.AddSeconds(-1));

                // All partitions that are older than the previous window, should be compressed into the provided partition
                // size
                return new AgePoint(previousWindow.StartTime, setting.PartitionSize);
            })
            .ToList();
    }
}
