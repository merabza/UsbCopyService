using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using UsbCopyService.Jobs;
using UsbCopyService.Settings;
using UsbCopyServiceShared.Contracts;

namespace UsbCopyService.Tests;

public sealed class JobManagerTests : IDisposable
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(30);

    private readonly JobTestEnvironment _environment = new();

    //Id of the first offered package (for tests with a running job)
    private readonly TaskCompletionSource<string> _firstPackageId =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly RecordingLogger<JobManager> _logger = new();

    public void Dispose()
    {
        _environment.Dispose();
    }

    private JobManager CreateJobManager(UsbCopySettings settings)
    {
        return new JobManager(_logger, TestHubContext.Create((_, method, payload) =>
        {
            if (method == UsbCopyHubEvents.ReceivePackageReady)
            {
                _firstPackageId.TrySetResult(JsonSerializer.Deserialize<PackageManifest>(payload)!.PackageId);
            }
        }), settings);
    }

    //Running job that waits for the first acknowledgement; its TTL is zero, so detaching cancels it at once
    private (JobManager JobManager, string JobId) StartWaitingJob(string connectionId)
    {
        _environment.AddSourceFile(null, "a.txt", 100);
        UsbCopySettings settings = _environment.CreateSettings();
        settings.DetachedJobTtlMinutes = 0;
        JobManager jobManager = CreateJobManager(settings);
        (string? jobId, string? error) = jobManager.StartJob(connectionId, "Test", []);
        Assert.Null(error);
        return (jobManager, jobId!);
    }

    [Fact]
    public void StartJob_WithoutWorkPath_ReturnsError()
    {
        // Arrange
        UsbCopySettings settings = _environment.CreateSettings();
        settings.WorkPath = null;
        JobManager jobManager = CreateJobManager(settings);

        // Act
        (string? jobId, string? error) = jobManager.StartJob("connection1", "Test", []);

        // Assert
        Assert.Null(jobId);
        Assert.Equal("WorkPath is not configured on the service side", error);
    }

    [Fact]
    public void StartJob_UnknownProject_ReturnsError()
    {
        // Arrange
        JobManager jobManager = CreateJobManager(_environment.CreateSettings());

        // Act
        (string? jobId, string? error) = jobManager.StartJob("connection1", "Unknown", []);

        // Assert
        Assert.Null(jobId);
        Assert.Equal("Project Unknown is not found on the service side", error);
    }

    [Fact]
    public void StartJob_ProjectWithoutFileStorage_ReturnsError()
    {
        // Arrange
        UsbCopySettings settings = _environment.CreateSettings();
        settings.Projects["Test"].FileStorageName = " ";
        JobManager jobManager = CreateJobManager(settings);

        // Act
        (string? jobId, string? error) = jobManager.StartJob("connection1", "Test", []);

        // Assert
        Assert.Null(jobId);
        Assert.Equal("File storage is not specified for project Test", error);
    }

    [Fact]
    public void StartJob_UnknownFileStorage_ReturnsError()
    {
        // Arrange
        UsbCopySettings settings = _environment.CreateSettings();
        settings.Projects["Test"].FileStorageName = "Missing";
        JobManager jobManager = CreateJobManager(settings);

        // Act
        (string? jobId, string? error) = jobManager.StartJob("connection1", "Test", []);

        // Assert
        Assert.Null(jobId);
        Assert.Equal("File storage Missing is not found", error);
    }

    [Fact]
    public void StartJob_UnknownExcludeSet_ReturnsError()
    {
        // Arrange
        UsbCopySettings settings = _environment.CreateSettings();
        settings.Projects["Test"].ExcludeSetName = "Missing";
        JobManager jobManager = CreateJobManager(settings);

        // Act
        (string? jobId, string? error) = jobManager.StartJob("connection1", "Test", []);

        // Assert
        Assert.Null(jobId);
        Assert.Equal("Exclude set Missing is not found", error);
    }

    [Fact]
    public void StartJob_SecondJobOnSameConnection_ReturnsError()
    {
        // Arrange
        (JobManager jobManager, _) = StartWaitingJob("connection1");

        // Act
        (string? jobId, string? error) = jobManager.StartJob("connection1", "Test", []);
        jobManager.DetachForConnection("connection1");

        // Assert
        Assert.Null(jobId);
        Assert.Equal("Another job is already running on this connection", error);
    }

    [Theory]
    [InlineData("")]
    [InlineData("not-a-job-id")]
    [InlineData("0123456789ABCDEF0123456789ABCDEF")]
    [InlineData("0123456789abcdef0123456789abcdef0")]
    [InlineData("0123456789abcdef0123456789abcde")]
    public void ResumeJob_InvalidJobId_ReturnsNotFound(string jobId)
    {
        // Arrange
        JobManager jobManager = CreateJobManager(_environment.CreateSettings());

        // Act
        ResumeJobResult result = jobManager.ResumeJob("connection1", jobId);

        // Assert
        Assert.Equal(EResumeJobStatus.NotFound, result.Status);
    }

    [Fact]
    public void ResumeJob_ConnectionOwnsAnotherJob_ReturnsBusy()
    {
        // Arrange
        (JobManager jobManager, _) = StartWaitingJob("connection1");

        // Act
        ResumeJobResult result = jobManager.ResumeJob("connection1", Guid.NewGuid().ToString("N"));
        jobManager.DetachForConnection("connection1");

        // Assert
        Assert.Equal(EResumeJobStatus.Busy, result.Status);
        Assert.Equal("Another job is already running on this connection", result.ErrorMessage);
    }

    [Fact]
    public void ResumeJob_JobStillAttachedToAnotherConnection_ReturnsBusy()
    {
        // Arrange
        (JobManager jobManager, string jobId) = StartWaitingJob("connection1");

        // Act
        ResumeJobResult result = jobManager.ResumeJob("connection2", jobId);
        jobManager.DetachForConnection("connection1");

        // Assert
        Assert.Equal(EResumeJobStatus.Busy, result.Status);
        Assert.Equal("Job is still attached to a previous connection", result.ErrorMessage);
    }

    [Fact]
    public void ResumeJob_FromOwningConnection_ReturnsAttached()
    {
        // Arrange
        (JobManager jobManager, string jobId) = StartWaitingJob("connection1");

        // Act
        ResumeJobResult result = jobManager.ResumeJob("connection1", jobId);
        jobManager.DetachForConnection("connection1");

        // Assert
        Assert.Equal(EResumeJobStatus.Attached, result.Status);
    }

    [Fact]
    public void ResumeJob_WithoutWorkPath_ReturnsFailed()
    {
        // Arrange
        UsbCopySettings settings = _environment.CreateSettings();
        settings.WorkPath = " ";
        JobManager jobManager = CreateJobManager(settings);

        // Act
        ResumeJobResult result = jobManager.ResumeJob("connection1", Guid.NewGuid().ToString("N"));

        // Assert
        Assert.Equal(EResumeJobStatus.Failed, result.Status);
        Assert.Equal("WorkPath is not configured on the service side", result.ErrorMessage);
    }

    [Fact]
    public void ResumeJob_NoSavedState_ReturnsNotFound()
    {
        // Arrange
        JobManager jobManager = CreateJobManager(_environment.CreateSettings());

        // Act
        ResumeJobResult result = jobManager.ResumeJob("connection1", Guid.NewGuid().ToString("N"));

        // Assert
        Assert.Equal(EResumeJobStatus.NotFound, result.Status);
    }

    [Fact]
    public void ResumeJob_SavedStateOfAnotherJob_ReturnsNotFound()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        JobStateStore.Save(Directory.CreateDirectory(_environment.GetJobDir(jobId)).FullName,
            new JobState { JobId = Guid.NewGuid().ToString("N"), ProjectName = "Test", Phase = EJobPhase.Staging });
        JobManager jobManager = CreateJobManager(_environment.CreateSettings());

        // Act
        ResumeJobResult result = jobManager.ResumeJob("connection1", jobId);

        // Assert
        Assert.Equal(EResumeJobStatus.NotFound, result.Status);
    }

    [Fact]
    public void ResumeJob_StagingJobOfRemovedProject_ReturnsFailed()
    {
        // Arrange
        string jobId = Guid.NewGuid().ToString("N");
        JobStateStore.Save(Directory.CreateDirectory(_environment.GetJobDir(jobId)).FullName,
            new JobState { JobId = jobId, ProjectName = "Removed", Phase = EJobPhase.Staging });
        JobManager jobManager = CreateJobManager(_environment.CreateSettings());

        // Act
        ResumeJobResult result = jobManager.ResumeJob("connection1", jobId);

        // Assert
        Assert.Equal(EResumeJobStatus.Failed, result.Status);
        Assert.Equal("Project Removed is no longer configured on the service side", result.ErrorMessage);
    }

    [Fact]
    public void AckPackage_UnknownJob_IsIgnored()
    {
        // Arrange
        JobManager jobManager = CreateJobManager(_environment.CreateSettings());

        // Act
        jobManager.AckPackage("connection1", "unknown", "package", true, null);

        // Assert
        Assert.True(_logger.Contains(LogLevel.Warning, "Ack for unknown job unknown ignored"));
    }

    [Fact]
    public async Task AckPackage_FromForeignConnection_IsIgnored()
    {
        // Arrange
        (JobManager jobManager, string jobId) = StartWaitingJob("connection1");
        string packageId = await _firstPackageId.Task.WaitAsync(TestTimeout);

        // Act
        jobManager.AckPackage("foreign", jobId, packageId, true, null);

        // Assert: the package is still current, the job keeps waiting for the acknowledgement
        Assert.True(_logger.Contains(LogLevel.Warning, $"Ack for job {jobId} from foreign connection ignored"));
        Assert.NotNull(jobManager.ResolvePackage(jobId, packageId));
        jobManager.DetachForConnection("connection1");
    }

    [Fact]
    public async Task ResolvePackage_UnknownJobOrPackage_ReturnsNull()
    {
        // Arrange
        (JobManager jobManager, string jobId) = StartWaitingJob("connection1");
        string packageId = await _firstPackageId.Task.WaitAsync(TestTimeout);

        // Act
        PackageSource? current = jobManager.ResolvePackage(jobId, packageId);
        PackageSource? unknownPackage = jobManager.ResolvePackage(jobId, "unknown");
        PackageSource? unknownJob = jobManager.ResolvePackage("unknown", packageId);
        jobManager.DetachForConnection("connection1");

        // Assert
        Assert.NotNull(current);
        Assert.Null(unknownPackage);
        Assert.Null(unknownJob);
    }

    [Fact]
    public void DetachForConnection_UnknownConnection_DoesNothing()
    {
        // Arrange
        JobManager jobManager = CreateJobManager(_environment.CreateSettings());

        // Act
        jobManager.DetachForConnection("unknown");

        // Assert
        Assert.DoesNotContain(_logger.Entries, entry => entry.Message.Contains("detaching", StringComparison.Ordinal));
    }
}
