using Microsoft.Extensions.DependencyInjection;
using Shared.Partitions;

namespace Shared.Protobuf;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddProtobufPartitionFactory<T>(this IServiceCollection services, object key) where T : class
    {
        services.AddKeyedSingleton<IPartitionFactory<T>>(key, (sp, _) => new ProtobufPartitionFactory<T>());

        return services;
    }
}
