using System;
using UsbCopyService.Settings;

namespace UsbCopyService.Tests;

public sealed class UsbCopySettingsTests
{
    [Fact]
    public void Defaults_MatchDocumentedValues()
    {
        // Act
        var settings = new UsbCopySettings();

        // Assert
        Assert.Equal(4, settings.SmallFileMaxSizeMb);
        Assert.Equal(200, settings.ArchiveVolumeMaxSizeMb);
        Assert.Equal(256, settings.PartMaxSizeMb);
        Assert.Equal(60, settings.AckTimeoutMinutes);
        Assert.Equal(1440, settings.DetachedJobTtlMinutes);
        Assert.Equal(3, settings.MaxParallelDownloads);
        Assert.Equal(3, settings.DownloadRetryCount);
        Assert.Equal(30, settings.DownloadRetryDelaySeconds);
        Assert.True(settings.CleanWorkPathOnStart);
        Assert.Empty(settings.FileStorages);
        Assert.Empty(settings.ExcludeSets);
        Assert.Empty(settings.Projects);
    }

    [Fact]
    public void ByteAndTimeProperties_ConvertFromConfiguredUnits()
    {
        // Arrange
        var settings = new UsbCopySettings
        {
            SmallFileMaxSizeMb = 3,
            ArchiveVolumeMaxSizeMb = 5000,
            PartMaxSizeMb = 7,
            DetachedJobTtlMinutes = 90,
            DownloadRetryDelaySeconds = 45
        };

        // Act & Assert
        Assert.Equal(3L * 1024 * 1024, settings.SmallFileMaxSizeBytes);
        Assert.Equal(5000L * 1024 * 1024, settings.ArchiveVolumeMaxSizeBytes);
        Assert.Equal(7L * 1024 * 1024, settings.PartMaxSizeBytes);
        Assert.Equal(TimeSpan.FromMinutes(90), settings.DetachedJobTtl);
        Assert.Equal(TimeSpan.FromSeconds(45), settings.DownloadRetryDelay);
    }
}
