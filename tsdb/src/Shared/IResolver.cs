namespace Shared;

public interface IResolver<T>
{
    int ResolveShard(T entity);
    DateTimeOffset ResolveTimestamp(T entity);
}
