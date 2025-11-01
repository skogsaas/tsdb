using Shared.Partitions;
using System.Text.Json;

namespace Shared.Extensions;

public static class ContainerExtensions
{
    public static async Task<IList<PartitionMetadata>> ListPartitionsAsync(this IContainer container, CancellationToken cancellationToken)
    {
        var blobs = await container.ListBlobsAsync(path: null, cancellationToken: cancellationToken);

        var metadataBlobs = blobs
            .Where(blob => blob.Name == Constants.MetaName)
            .ToList();

        // Load all metadata blobs
        var partitions = new List<PartitionMetadata>();

        foreach (var blob in metadataBlobs)
        {
            await using var stream = await blob.OpenReadAsync(cancellationToken);
            var metadata = await JsonSerializer.DeserializeAsync<PartitionMetadata>(stream, options: null, cancellationToken);

            if (metadata != null)
            {
                partitions.Add(metadata);
            }
        }

        return partitions;
    }
}
