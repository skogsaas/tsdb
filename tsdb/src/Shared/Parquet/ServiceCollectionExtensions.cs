using Microsoft.Extensions.DependencyInjection;
using Shared.Partitions;

namespace Shared.Parquet;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddParquetPartitionFactory<T>(this IServiceCollection services, object key, int rowGroupSize = 150_000) where T : class, new()
    {
        services.AddKeyedSingleton<IPartitionFactory<T>>(key, (sp, _) => new ParquetPartitionFactory<T>(rowGroupSize));
        
        return services;
    }
}
