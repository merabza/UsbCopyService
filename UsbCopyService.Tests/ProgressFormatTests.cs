using System;
using UsbCopyService.Jobs;

namespace UsbCopyService.Tests;

public sealed class ProgressFormatTests
{
    [Theory]
    [InlineData(0, "0 B")]
    [InlineData(1023, "1023 B")]
    [InlineData(1024, "1.0 KB")]
    [InlineData(1536, "1.5 KB")]
    [InlineData(1024L * 1024, "1.0 MB")]
    [InlineData(1024L * 1024 * 1024 * 1024 * 1024, "1024.0 TB")]
    [InlineData(5L * 1024 * 1024, "5.0 MB")]
    [InlineData(3L * 1024 * 1024 * 1024 + 512L * 1024 * 1024, "3.5 GB")]
    [InlineData(2L * 1024 * 1024 * 1024 * 1024, "2.0 TB")]
    public void Bytes_UsesBinaryUnits(long bytes, string expected)
    {
        Assert.Equal(expected, ProgressFormat.Bytes(bytes));
    }

    [Theory]
    [InlineData(0, "00:00:00")]
    [InlineData(59, "00:00:59")]
    [InlineData(3599, "00:59:59")]
    [InlineData(3725, "01:02:05")]
    [InlineData(93600, "26:00:00")]
    public void Duration_ShowsTotalHoursMinutesAndSeconds(int seconds, string expected)
    {
        Assert.Equal(expected, ProgressFormat.Duration(TimeSpan.FromSeconds(seconds)));
    }

    [Fact]
    public void Speed_IsBytesPerSecondOrDashWithoutDuration()
    {
        Assert.Equal("5.0 MB/s", ProgressFormat.Speed(10L * 1024 * 1024, TimeSpan.FromSeconds(2)));
        Assert.Equal("512 B/s", ProgressFormat.Speed(1024, TimeSpan.FromSeconds(2)));
        Assert.Equal("-", ProgressFormat.Speed(100, TimeSpan.Zero));
    }
}
