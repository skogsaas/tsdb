using Azure.Storage.Blobs;
using Microsoft.Extensions.Logging;

namespace Shared.Azure;

/*
public class AzureBlobPartition<T> : IPartition<T> where T : class
{
    private readonly BlobContainerClient _containerClient;
    private readonly Func<string, string, IShard<T>> _chunkFactory;
    private readonly ILogger<AzureBlobPartition<T>> _logger;

    public string Id { get; init; }
    public string ChunkSize { get; init; }

    public AzureBlobPartition(
        string repositoryId, 
        BlobContainerClient containerClient,
        string chunkSize,
        Func<string, string, IShard<T>> chunkFactory,
        ILogger<AzureBlobPartition<T>> logger)
    {
        Id = repositoryId;
        _containerClient = containerClient;
        ChunkSize = chunkSize;
        _chunkFactory = chunkFactory;
        _logger = logger;
    }

    public IShard<T> GetChunk(string chunkId)
    {
        return _chunkFactory(Id, chunkId);
    }

    public async Task<IList<IShard<T>>> GetChunksAsync(string? startId, string? endId, CancellationToken cancellationToken = default)
    {
        var pages = _containerClient.GetBlobsAsync(prefix: Id, cancellationToken: cancellationToken);
        var result = new List<IShard<T>>();

        await foreach (var page in pages.AsPages())
        {
            foreach(var blob in page.Values)
            {
                if(startId != null && string.CompareOrdinal(blob.Name, startId) < 0)
                { 
                    continue;
                }

                if (endId != null && string.CompareOrdinal(blob.Name, endId) > 0)
                {
                    continue;
                }

                var chunk = _chunkFactory(Id, blob.Name);
                result.Add(chunk);
            }
        }

        return result;
    }
}
*/