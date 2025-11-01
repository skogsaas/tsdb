using Ingester.Hosts;
using Insite.OpenTelemetry;
using Insite.Tsdb.Ingester.Mock;
using Insite.Tsdb.Ingester.Models;
using Insite.Tsdb.Ingester.Services;
using Shared;
using Shared.Files;
using Shared.Hosts;
using Shared.Parquet;
using Shared.Protobuf;
using Shared.Settings;

namespace Ingester;

public class Program
{
    public static void Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        var services = builder.Services;
        var configuration = builder.Configuration;

        builder.AddOpenTelemetry()
            .WithTracing(trace =>
            {
                trace.AddAspNetCoreInstrumentationDefault();
            })
            .WithMetrics(metrics =>
            {
                metrics.AddDefaultMeters();
            });

        // Add services to the container.
        services.AddControllers();

        services.AddKeyedFileContainer("lts", Path.Combine(@"./data", "lts"));

        // Used by the ingest host to store the WAL and WBL.
        services.AddKeyedFileContainer("wal", Path.Combine(@"./data", "wal"));
        services.AddKeyedFileContainer("wbl", Path.Combine(@"./data", "wbl"));

        // Used by the compressor host to store data while compressing.
        services.AddKeyedFileContainer("cache", Path.Combine(@"./data", "cache"));

        services.AddSingleton<IResolver<MeasurementData>, ShardResolver>();

        services.AddParquetPartitionFactory<MeasurementData>("lts", rowGroupSize: 150_000);
        //services.AddProtobufPartitionFactory<MeasurementData>("cache");

        services.Configure<PartitioningSettings>(configuration.GetSection("Partitioning"));
        services.Configure<IngestionSettings>(configuration.GetSection("Ingest"));

        services.AddIngestHost<MeasurementData>();
        //services.AddCompressorHost<MeasurementData>();

        // Add mock data generator instead of the actual EventHub listener service
        services.AddSingleton<IEventHubListenerService, MockEventHubListenerService>(sp => new MockEventHubListenerService(
            partitions: 32,
            series: 2000,   
            interval: TimeSpan.FromMilliseconds(10),
            weights: [
                Tuple.Create(TimeSpan.FromSeconds(0), 1.0),
                //Tuple.Create(TimeSpan.FromSeconds(30), 0.25),
                //Tuple.Create(TimeSpan.FromMinutes(5), 0.25),
            ]));

        services.AddHostedService<EventHubHost>();
        
        var app = builder.Build();

        // Configure the HTTP request pipeline.

        app.UseAuthorization();

        app.MapControllers();

        app.Run();
    }
}
