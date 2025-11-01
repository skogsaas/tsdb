using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Shared.Extensions;
using Shared.Partitions;
using Shared.Settings;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Runtime;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Shared.Hosts;

public class QueryHost<T> : BackgroundService, IQueryService<T>
{
    private readonly IContainer _ltsContainer;
    private readonly IContainer _cacheContainer;
    private readonly IPartitionFactory<T> _partitionFactory;
    private readonly IResolver<T> _resolver;
    private readonly QuerySettings _settings;
    private readonly ILogger<CompressorHost<T>> _logger;

    private IList<PartitionMetadata> _ltsPartitions = new List<PartitionMetadata>();
    private IList<IPartition<T>> _cachePartitions = new List<IPartition<T>>();

    public QueryHost(
        [FromKeyedServices("lts")] IContainer ltsContainer,
        [FromKeyedServices("cache")] IContainer cacheContainer,
        [FromKeyedServices("lts")] IPartitionFactory<T> partitionFactory,
        IResolver<T> resolver,
        IOptions<QuerySettings> options,
        ILogger<CompressorHost<T>> logger)
    {
        _ltsContainer = ltsContainer;
        _cacheContainer = cacheContainer;
        _partitionFactory = partitionFactory;
        _resolver = resolver;
        _settings = options.Value;
        _logger = logger;
    }

    public async IAsyncEnumerable<T> QueryAsync(
        int shardKey,
        DateTimeOffset? startAt,
        DateTimeOffset? endAt,
        CancellationToken cancellationToken = default)
    {
        // Find all partitions that should be a part of the query.
        var partitions = _ltsPartitions
            .Where(p => (!startAt.HasValue || p.Contains(startAt.Value) && (!endAt.HasValue || p.Contains(endAt.Value))))
            .ToList();

        // Correlate with cached partitions.
        var missingPartitions = partitions
            .Where(p => _cachePartitions.All(cp => cp.Id != p.Id))
            .ToList();

        var cachedPartitions = _cachePartitions
            .Where(p => partitions.Any(cp => cp.Id == p.Id))
            .ToList();

        // Start downloading missing partitions
        var tasks = missingPartitions
            .Select(p => DownloadPartitionAsync(p, cancellationToken))
            .ToList();

        // While partitions are being downloaded, query the cached partitions.
        foreach(var partition in cachedPartitions)
        {
            var shardId = shardKey % partition.Shards.Count;
            var shard = partition.Shards[shardId];

            await foreach(var entity in shard.ReadAsync(cancellationToken))
            {
                if(_resolver.ResolveShard(entity) != shardKey) 
                {
                    continue;
                }

                var timestamp = _resolver.ResolveTimestamp(entity);

                if ((!startAt.HasValue || timestamp >= startAt.Value) && 
                    (!endAt.HasValue || timestamp <= endAt.Value))
                {
                    yield return entity;
                }
            }
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await LoadCachedPartitionsAsync(stoppingToken);
        await LoadLtsPartitionsAsync(stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            // Read manifest list from long term storage and always know about all partitions.
            await LoadLtsPartitionsAsync(stoppingToken);

            // Recycle cached storage not activly in use.
            await RecycleUnusedPartitionsAsync(stoppingToken);

            // TODO: Get this delay from settings.
            await Task.Delay(TimeSpan.FromMinutes(1), stoppingToken);
        }
    }

    private async Task LoadLtsPartitionsAsync(CancellationToken cancellationToken)
    {
        // Find all metadata blobs
        _ltsPartitions = await _ltsContainer.ListPartitionsAsync(cancellationToken);
    }

    private async Task LoadCachedPartitionsAsync(CancellationToken cancellationToken)
    {
        // Find all metadata blobs
        var cachedPartitions = await _cacheContainer.ListPartitionsAsync(cancellationToken);

        _cachePartitions = await Task.WhenAll(cachedPartitions.Select(metadata => _partitionFactory.CreateAsync(_cacheContainer, metadata, cancellationToken)));
    }

    private async Task RecycleUnusedPartitionsAsync(CancellationToken stoppingToken)
    {
        throw new NotImplementedException();
    }

    private async Task<IPartition<T>> DownloadPartitionAsync(PartitionMetadata metadata, CancellationToken cancellationToken)
    {
        var ltsPartition = await _partitionFactory.CreateAsync(_ltsContainer, metadata, cancellationToken);
        var cachePartition = await _partitionFactory.CreateAsync(_cacheContainer, metadata, cancellationToken);

        // Download all shards
        foreach (var i in Enumerable.Range(0, ltsPartition.Shards.Count))
        {
            var ltsBlob = ltsPartition.Shards[i].Blob;
            var cacheBlob = cachePartition.Shards[i].Blob;

            await ltsBlob.CopyToAsync(cacheBlob, cancellationToken);
        }

        // Write metadata
        await cachePartition.WriteMetadataAsync(cancellationToken);

        // Add to list of cached partitions
        _cachePartitions.Add(cachePartition);

        return cachePartition;
    }
}
