using System.Threading.Channels;

namespace Shared.Partitions;

internal class StreamingShard<T>
{
    private readonly IShard<T> _shard;
    private readonly int _capacity;
    private readonly object _lock = new();

    private Channel<T>? _channel;
    private Task? _task;

    public int Id => _shard.Id;
    public int Count => _shard.Count;
    public IBlob Blob => _shard.Blob;

    public StreamingShard(IShard<T> shard, int capacity)
    {
        _shard = shard;
        _capacity = capacity;
    }

    public Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        if (_channel == null)
        {
            return Task.CompletedTask;
        }

        _channel.Writer.TryComplete();

        return _task!;
    }

    public IAsyncEnumerable<T> ReadAsync(CancellationToken cancellationToken = default)
    {
        return _shard.ReadAsync(cancellationToken);
    }

    public ValueTask WriteAsync(T entity, CancellationToken cancellationToken = default)
    {
        if (_channel == null)
        {
            Start();
        }

        return _channel!.Writer.WriteAsync(entity, cancellationToken);
    }

    private void Start()
    {
        lock(_lock)
        {
            if (_channel != null)
            {
                return;
            }

            _channel = Channel.CreateBounded<T>(_capacity);
            _task = Task.Run(() => _shard.AppendAsync(_channel.Reader.ReadAllAsync(CancellationToken.None)));
        }
    }
}