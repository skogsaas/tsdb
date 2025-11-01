using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Specialized;
using Microsoft.Extensions.Logging;
using System.Runtime.CompilerServices;

namespace Shared.Azure;

/*
public class AzureBlobShard<T> : IShard<T> where T : class
{
    private readonly ISerializer<T> _serializer;
    private readonly BlobContainerClient _containerClient;
    private readonly ILogger<AzureBlobShard<T>> _logger;
    private AppendBlobClient? _blobClient;
    private readonly string _repositoryId;

    public string Id { get; init; }

    public AzureBlobShard(
        string repositoryId,
        string chunkId,
        ISerializer<T> serializer,
        BlobContainerClient containerClient,
        ILogger<AzureBlobShard<T>> logger)
    {
        _repositoryId = repositoryId;
        Id = chunkId;
        _serializer = serializer;
        _containerClient = containerClient;
        _logger = logger;
    }

    public async IAsyncEnumerable<T> ReadAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var blobClient = await GetBlobClientAsync(cancellationToken);
        var stream = await blobClient.OpenReadAsync(cancellationToken: cancellationToken);

        await foreach (var measurement in _serializer.DeserializeAsync(stream))
        {
            yield return measurement;
        }
    }

    public async Task WriteAsync(IAsyncEnumerable<T> measurements, CancellationToken cancellationToken)
    {
        var blobClient = await GetBlobClientAsync(cancellationToken);
        var leaseClient = blobClient.GetBlobLeaseClient();

        // TODO: Maybe retry in case the lease is already taken?
        await leaseClient.AcquireAsync(TimeSpan.FromSeconds(60), cancellationToken: cancellationToken);

        // TODO: Should maybe ensure the lease is renewed in case of a long write operation.

        try
        {
            // Open a write stream to the blob. This will overwrite any existing content.
            using var stream = await blobClient.OpenWriteAsync(overwrite: true, cancellationToken: cancellationToken);

            // Serialize and stream measurements to the blob.
            await _serializer.SerializeAsync(measurements, stream);

            // Flush and close the stream.
            await stream.FlushAsync(cancellationToken);
        }
        catch(Exception ex)
        {
            _logger.LogError(ex, $"Failed to write to chunk: '{_repositoryId}/{Id}'");
            throw;
        }
        finally
        {
            await leaseClient.ReleaseAsync(cancellationToken: cancellationToken);
        }        
    }

    public async Task AppendAsync(IAsyncEnumerable<T> measurement, CancellationToken cancellationToken)
    {
        var blobClient = await GetBlobClientAsync(cancellationToken);

        // TODO: In case of a failure, we should first check for a lease. If it's leased, it might be in
        // the process of being compacted. If it's not leased, we should just retry, and assume this is a
        // transient error.
        try
        {
            // Create a new memory stream to serialize the measurements.
            using var stream = new MemoryStream();

            // Serialize measurements to the stream.
            await _serializer.SerializeAsync(measurement, stream);

            // Write the stream to the append blob.
            await blobClient.AppendPartitionAsync(stream, cancellationToken: cancellationToken);
        }
        catch (RequestFailedException ex)
        {
            _logger.LogError(ex, "Failed to append to WAL.");
            throw;
        }
    }

    public async Task DeleteAsync(CancellationToken cancellationToken)
    {
        var blobClient = await GetBlobClientAsync(cancellationToken);
        await blobClient.DeleteIfExistsAsync(cancellationToken: cancellationToken);
    }

    private async Task<AppendBlobClient> GetBlobClientAsync(CancellationToken cancellationToken)
    {
        if (_blobClient != null)
        {
            return _blobClient;
        }

        _blobClient = _containerClient.GetAppendBlobClient(Id);
        await _blobClient.CreateIfNotExistsAsync(cancellationToken: cancellationToken);

        return _blobClient;
    }
}
*/