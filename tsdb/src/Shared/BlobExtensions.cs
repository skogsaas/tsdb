namespace Shared;

public static class BlobExtensions
{
    public static async Task CopyToAsync(this IBlob source, IBlob target, CancellationToken cancellationToken)
    {
        using var targetStream = await target.OpenWriteAsync(cancellationToken);
        using var sourceStream = await source.OpenReadAsync(cancellationToken);

        await sourceStream.CopyToAsync(targetStream, cancellationToken);
        await sourceStream.FlushAsync(cancellationToken);
    }
}
