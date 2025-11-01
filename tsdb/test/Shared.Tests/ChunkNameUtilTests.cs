using Shared.Partitions;

namespace Shared.Tests;

public class ChunkNameUtilTests
{
    [Fact]
    public void _1m()
    {
        // Arrange
        var chunkSize = "1m";
        var timestamp = new DateTimeOffset(2024, 1, 1, 10, 01, 00, TimeSpan.Zero);

        // Act
        var result = PartitionUtils.GetId(chunkSize, timestamp);

        // Assert
        Assert.Equal("2024-01-01-10-01", result);
    }

    [Fact]
    public void _2m()
    {
        // Arrange
        var chunkSize = "2m";
        var timestamp = new DateTimeOffset(2024, 1, 1, 10, 05, 00, TimeSpan.Zero);

        // Act
        var result = PartitionUtils.GetId(chunkSize, timestamp);

        // Assert
        Assert.Equal("2024-01-01-10-04", result);
    }

    [Fact]
    public void _3h()
    {
        // Arrange
        var chunkSize = "3h";
        var timestamp = new DateTimeOffset(2024, 1, 1, 10, 05, 00, TimeSpan.Zero);

        // Act
        var result = PartitionUtils.GetId(chunkSize, timestamp);

        // Assert
        Assert.Equal("2024-01-01-09", result);
    }

    [Fact]
    public void _4d()
    {
        // Arrange
        var chunkSize = "4d";
        var timestamp = new DateTimeOffset(2024, 1, 9, 10, 05, 00, TimeSpan.Zero);

        // Act
        var result = PartitionUtils.GetId(chunkSize, timestamp);

        // Assert
        Assert.Equal("2024-01-08", result);
    }

    [Fact]
    public void _5M()
    {
        // Arrange
        var chunkSize = "5M";
        var timestamp = new DateTimeOffset(2024, 8, 5, 10, 05, 00, TimeSpan.Zero);

        // Act
        var result = PartitionUtils.GetId(chunkSize, timestamp);

        // Assert
        Assert.Equal("2024-05", result);
    }

    [Fact]
    public void _1234y()
    {
        // Arrange
        var chunkSize = "1234y";
        var timestamp = new DateTimeOffset(2024, 8, 5, 10, 05, 00, TimeSpan.Zero);

        // Act
        var result = PartitionUtils.GetId(chunkSize, timestamp);

        // Assert
        Assert.Equal("2024", result);
    }
}