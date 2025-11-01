namespace Shared.Partitions;

public interface IWriteService<T>
{
    Task WriteAsync(IEnumerable<T> entities, CancellationToken cancellationToken = default);
}
