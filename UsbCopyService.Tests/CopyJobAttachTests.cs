using System;
using System.IO;
using System.Threading.Tasks;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Logging;
using Moq;
using UsbCopyService.Hubs;
using UsbCopyService.Jobs;
using UsbCopyService.Settings;

namespace UsbCopyService.Tests;

public sealed class CopyJobAttachTests
{
    private readonly RecordingLogger<CopyJob> _logger = new();

    //Job restored from disk but not started, so the attach logic is tested on its own
    private CopyJob CreateJob(int detachedJobTtlMinutes = 1440)
    {
        var state = new JobState
        {
            JobId = Guid.NewGuid().ToString("N"),
            ProjectName = "Test",
            Phase = EJobPhase.Transferring,
            CreatedAtUtc = DateTime.UtcNow
        };
        return new CopyJob(_logger, Mock.Of<IHubContext<UsbCopyHub>>(),
            new UsbCopySettings { WorkPath = Path.GetTempPath(), DetachedJobTtlMinutes = detachedJobTtlMinutes },
            "first", state, null, null);
    }

    [Fact]
    public void Constructor_RestoredJob_IsAttachedToGivenConnection()
    {
        // Arrange & Act
        // ReSharper disable once using
        using CopyJob job = CreateJob();

        // Assert
        Assert.Equal("first", job.CurrentConnectionId);
        Assert.Equal(32, job.JobId.Length);
        Assert.False(job.IsFinished);
    }

    [Fact]
    public void TryAttach_SameConnection_ReturnsTrue()
    {
        // Arrange
        // ReSharper disable once using
        using CopyJob job = CreateJob();

        // Act & Assert
        Assert.True(job.TryAttach("first"));
    }

    [Fact]
    public void TryAttach_WhileAttachedToAnotherConnection_ReturnsFalse()
    {
        // Arrange
        // ReSharper disable once using
        using CopyJob job = CreateJob();

        // Act
        bool attached = job.TryAttach("second");

        // Assert
        Assert.False(attached);
        Assert.Equal("first", job.CurrentConnectionId);
    }

    [Fact]
    public void TryAttach_AfterDetach_AttachesOnlyTheFirstNewConnection()
    {
        // Arrange
        // ReSharper disable once using
        using CopyJob job = CreateJob();

        // Act
        job.Detach();
        string? detachedConnection = job.CurrentConnectionId;
        bool attached = job.TryAttach("second");
        bool attachedAgain = job.TryAttach("third");

        // Assert
        Assert.Null(detachedConnection);
        Assert.True(attached);
        Assert.False(attachedAgain);
        Assert.Equal("second", job.CurrentConnectionId);
    }

    [Fact]
    public async Task TryAttach_AfterDetachedTtlExpired_ReturnsFalse()
    {
        // Arrange: a zero TTL cancels through a timer, so wait a moment
        // ReSharper disable once using
        using CopyJob job = CreateJob(0);
        job.Detach();
        await Task.Delay(500);

        // Act
        bool attached = job.TryAttach("second");

        // Assert
        Assert.False(attached);
        Assert.Null(job.CurrentConnectionId);
    }

    [Fact]
    public void TryAttach_OnDisposedJob_LeavesConnectionUnassigned()
    {
        // Arrange
        // ReSharper disable once using
        using CopyJob job = CreateJob();
        job.Detach();
        job.Dispose();

        // Act
        bool attached = job.TryAttach("second");

        // Assert
        Assert.False(attached);
        Assert.Null(job.CurrentConnectionId);
    }

    [Fact]
    public void SetAck_WithoutOfferedPackage_IsIgnored()
    {
        // Arrange
        // ReSharper disable once using
        using CopyJob job = CreateJob();

        // Act
        job.SetAck("package", true, null);

        // Assert
        Assert.True(_logger.Contains(LogLevel.Warning, "Ack for unknown package package in job"));
    }

    [Fact]
    public void GetCurrentPackage_WithoutOfferedPackage_ReturnsNull()
    {
        // Arrange
        // ReSharper disable once using
        using CopyJob job = CreateJob();

        // Act & Assert
        Assert.Null(job.GetCurrentPackage("package"));
    }
}
