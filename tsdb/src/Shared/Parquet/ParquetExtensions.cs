using Parquet;
using Parquet.Serialization;

namespace Shared.Parquet;

public static class ParquetExtensions
{
    public static async Task<int> WriteParquetAsync<T>(
        this Stream stream,
        IAsyncEnumerable<T> entities,
        ParquetSerializerOptions? options,
        CancellationToken cancellationToken)
    {
        var count = 0;
        var rowGroupSize = options?.RowGroupSize ?? ParquetSerializerOptions.DefaultRowGroupSize;

        try
        {
            await using var writer = await ParquetWriter.CreateAsync(
                typeof(T).GetParquetSchema(false),
                stream,
                formatOptions: options?.ParquetOptions,
                append: stream.Length > 0,
                cancellationToken);

            var rowGroup = new List<T>(rowGroupSize);

            await foreach (var entity in entities.WithCancellation(cancellationToken))
            {
                rowGroup.Add(entity);
                count++;

                if (rowGroup.Count < rowGroupSize)
                {
                    continue;
                }

                await ParquetSerializer.SerializeRowGroupAsync(writer, rowGroup, cancellationToken);
                rowGroup.Clear();
            }

            if (rowGroup.Count > 0 || count == 0) // Always write at least one row group
            {
                await ParquetSerializer.SerializeRowGroupAsync(writer, rowGroup, cancellationToken);
            }

            await stream.FlushAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            Console.WriteLine(ex);
        }

        return count;
    }

    public static IAsyncEnumerable<T> ReadParquetAsync<T>(
        this Stream stream,
        ParquetSerializerOptions? options,
        CancellationToken cancellationToken) where T : new()
    {
        return ParquetSerializer.DeserializeAllAsync<T>(
            stream,
            options,
            cancellationToken);
    }
}
