using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using UsbCopyService.Jobs;

namespace UsbCopyService.Tests;

public sealed class RemoteTreeWalkerTests
{
    private static RemoteTreeWalker CreateWalker(FakeFileManager fileManager, string[] excludes,
        params string[] existingFiles)
    {
        return new RemoteTreeWalker(fileManager, excludes,
            new HashSet<string>(existingFiles, StringComparer.OrdinalIgnoreCase),
            new StagingProgress((_, _) => Task.CompletedTask));
    }

    [Fact]
    public async Task CollectAsync_ReportsScannedFoldersAndSelectedFilesToProgress()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt", 10);
        fileManager.AddFile("sub/b.txt", 20);
        fileManager.AddFile("sub/existing.txt", 30);
        var progress = new StagingProgress((_, _) => Task.CompletedTask);
        string[] existingFiles = ["sub/existing.txt"];
        var walker = new RemoteTreeWalker(fileManager, [],
            new HashSet<string>(existingFiles, StringComparer.OrdinalIgnoreCase), progress);

        // Act
        await walker.CollectAsync((_, _) => ValueTask.CompletedTask);

        // Assert
        Assert.StartsWith("Scanning: 2 folders, 2 files (30 B);", progress.BuildReport(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task CollectAsync_HandsOverFolderFilesBeforeDescendingIntoSubfolders()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("a.txt");
        fileManager.AddFile("sub/b.txt");
        RemoteTreeWalker walker = CreateWalker(fileManager, []);

        // Act
        WalkResult result = await walker.CollectAsync((entry, _) =>
        {
            fileManager.Events.Enqueue("selected:" + entry.WirePath);
            return ValueTask.CompletedTask;
        });

        // Assert
        string[] expectedEvents = ["list:", "selected:a.txt", "list:sub", "selected:sub/b.txt"];
        Assert.Equal(expectedEvents, fileManager.Events);
        string[] expectedFiles = ["a.txt", "sub/b.txt"];
        Assert.Equal(expectedFiles, result.Files.Select(file => file.WirePath));
    }

    [Fact]
    public async Task CollectAsync_AppliesUsbCopySelectionRules()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("keep.txt", 5);
        fileManager.AddFile("backup_20230515123045.bak");
        fileManager.AddFile("backup_20230516123045.bak");
        fileManager.AddFile("stale.txt.dwn");
        fileManager.AddFile("existing.txt");
        fileManager.AddFile("proj/obj/out.dll");
        fileManager.AddFile("proj/src/code.cs");
        fileManager.AddFile("skip#me/x.txt");
        fileManager.AddFile("skip@me/y.txt");
        RemoteTreeWalker walker = CreateWalker(fileManager, ["*/obj"], "EXISTING.txt");

        // Act
        WalkResult result = await walker.CollectAsync((_, _) => ValueTask.CompletedTask);

        // Assert
        string[] expectedFiles = ["backup_20230516123045.bak", "keep.txt", "proj/src/code.cs"];
        Assert.Equal(expectedFiles, result.Files.Select(file => file.WirePath).Order(StringComparer.Ordinal));
        Assert.Equal(5, result.Files.Single(file => file.WirePath == "keep.txt").FileLength);
        Assert.Equal(1, result.SkippedExisting);
    }

    [Fact]
    public async Task CollectAsync_FolderReadFailure_ThrowsJobErrorNamingTheFolder()
    {
        // Arrange
        var fileManager = new FakeFileManager();
        fileManager.AddFile("ok/a.txt");
        fileManager.AddFile("bad/b.txt");
        fileManager.FailFolder("bad", new IOException("421 Too many connections"));
        RemoteTreeWalker walker = CreateWalker(fileManager, []);

        // Act
        var exception = await Assert.ThrowsAsync<UsbCopyJobException>(() =>
            walker.CollectAsync((_, _) => ValueTask.CompletedTask));

        // Assert
        Assert.Contains("bad", exception.Message, StringComparison.Ordinal);
        Assert.IsType<IOException>(exception.InnerException);
    }
}
