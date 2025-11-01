using Azure.Storage.Blobs;
using Microsoft.Extensions.Logging;

namespace Shared.Azure;

/*
public class AzureBlobStore<T> : IStore<T> where T : class
{
    private const char Delimiter = '/';

    private readonly BlobContainerClient _containerClient;
    private readonly string _chunkSize;
    private readonly ISerializer<T> _serializer;
    private readonly ILoggerFactory _loggerFactory;

    public AzureBlobStore(
        BlobContainerClient containerClient,
        string chunkSize,
        ISerializer<T> serializer,
        ILoggerFactory loggerFactory)
    {
        _containerClient = containerClient;
        _chunkSize = chunkSize;
        _serializer = serializer;
        _loggerFactory = loggerFactory;
    }

    public IPartition<T> GetAsync(string repositoryId)
    {
        return new AzureBlobPartition<T>(
            repositoryId,
            _containerClient,
            _chunkSize,
            CreateChunk,
            _loggerFactory.CreateLogger<AzureBlobPartition<T>>());
    }

    public async Task<IList<IPartition<T>>> ListAsync(CancellationToken cancellationToken = default)
    {
        var pages = _containerClient.GetBlobsAsync(cancellationToken: cancellationToken);
        var result = new HashSet<string>();

        await foreach (var page in pages.AsPages())
        {
            foreach (var blob in page.Values)
            {
                result.Add(blob.Name.Split(Delimiter)[0]);
            }
        }

        return result
            .Select(GetAsync)
            .ToList();
    }

    private IShard<T> CreateChunk(string repositoryId, string chunkId)
    {
        return new AzureBlobShard<T>(
            repositoryId,
            chunkId,
            _serializer,
            _containerClient,
            _loggerFactory.CreateLogger<AzureBlobShard<T>>());
    }
}
*/