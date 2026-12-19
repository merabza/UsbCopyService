using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using ParametersManagement.LibFileParameters.Models;
using UsbCopyService.Jobs;
using UsbCopyService.Settings;
using UsbCopyServiceShared.Contracts;

namespace UsbCopyService.Tests;

//Environment for job tests: temporary source, work and destination folders, settings and helpers
public sealed class JobTestEnvironment : IDisposable
{
    public const int KiloByte = 1024;
    public const int MegaByte = 1024 * KiloByte;

    private static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(10);

    public JobTestEnvironment()
    {
        Directory.CreateDirectory(SourceDir);
        Directory.CreateDirectory(WorkDir);
        Directory.CreateDirectory(DestinationDir);
    }

    public string RootDir { get; } =
        Path.Combine(Path.GetTempPath(), "UsbCopyServiceTests", Guid.NewGuid().ToString("N"));

    public string SourceDir => Path.Combine(RootDir, "source");
    public string WorkDir => Path.Combine(RootDir, "work");
    public string DestinationDir => Path.Combine(RootDir, "destination");

    public void Dispose()
    {
        try
        {
            Directory.Delete(RootDir, true);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            //The temporary folder may still be in use, or an abandoned job may be deleting its work folder at the
            //same time (Windows then denies access); the operating system cleans it up
        }
    }

    public string GetJobDir(string jobId)
    {
        return Path.Combine(WorkDir, "job_" + jobId);
    }

    public UsbCopySettings CreateSettings()
    {
        return new UsbCopySettings
        {
            WorkPath = WorkDir,
            SmallFileMaxSizeMb = 1,
            ArchiveVolumeMaxSizeMb = 1,
            PartMaxSizeMb = 2,
            AckTimeoutMinutes = 1,
            MaxParallelDownloads = 3,
            DownloadRetryCount = 2,
            DownloadRetryDelaySeconds = 0,
            FileStorages = { ["Local"] = new FileStorageData { FileStoragePath = SourceDir } },
            Projects = { ["Test"] = new UsbCopyServiceProjectSettings { FileStorageName = "Local" } }
        };
    }

    //Creates a file in the source; files that must reach the destination are added to selected
    public void AddSourceFile(Dictionary<string, byte[]>? selected, string wirePath, int length)
    {
        byte[] content = WriteFile(Path.Combine(SourceDir, wirePath.Replace('/', Path.DirectorySeparatorChar)), length);
        selected?.Add(wirePath, content);
    }

    //Writes a file with deterministic content and returns the content for comparison
    public static byte[] WriteFile(string path, int length)
    {
        byte[] content = new byte[length];
        int seed = Path.GetFileName(path).Length;
        for (int i = 0; i < length; i++)
        {
            content[i] = (byte)((i * 31 + seed) % 251);
        }

        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllBytes(path, content);
        return content;
    }

    public static RemoteFileEntryState RootFileState(string fileName, long length)
    {
        return new RemoteFileEntryState { FileName = fileName, WirePath = fileName, FileLength = length };
    }

    public static PlannedPackageState ArchivePackage(string fileName, long length)
    {
        return new PlannedPackageState
        {
            PackageType = EPackageType.Archive, Files = [RootFileState(fileName, length)]
        };
    }

    public static PlannedPackageState WholeFilePackage(string fileName, long length)
    {
        return new PlannedPackageState
        {
            PackageType = EPackageType.WholeFile, Files = [RootFileState(fileName, length)], PartLength = length
        };
    }

    public static PlannedPackageState FilePartPackage(string fileName, long length, int partIndex, int partsTotal,
        long partOffset, long partLength)
    {
        return new PlannedPackageState
        {
            PackageType = EPackageType.FilePart,
            Files = [RootFileState(fileName, length)],
            PartIndex = partIndex,
            PartsTotal = partsTotal,
            PartOffset = partOffset,
            PartLength = partLength
        };
    }

    //Saves the state of a job interrupted in the Transferring phase, as a restarted service finds it on disk
    public string SaveTransferringState(string jobId, int nextPackageIndex, List<PlannedPackageState>? plan)
    {
        string jobDir = Directory.CreateDirectory(GetJobDir(jobId)).FullName;
        Directory.CreateDirectory(Path.Combine(jobDir, "src"));
        Directory.CreateDirectory(Path.Combine(jobDir, "out"));
        JobStateStore.Save(jobDir,
            new JobState
            {
                JobId = jobId,
                ProjectName = "Test",
                Phase = EJobPhase.Transferring,
                NextPackageIndex = nextPackageIndex,
                PackagesTotal = plan?.Count ?? 0,
                CreatedAtUtc = DateTime.UtcNow,
                Plan = plan
            });
        return jobDir;
    }

    public void AssertDestinationMatches(Dictionary<string, byte[]> expected)
    {
        string[] actualFiles =
        [
            .. Directory.EnumerateFiles(DestinationDir, "*", SearchOption.AllDirectories).Select(path =>
                    Path.GetRelativePath(DestinationDir, path).Replace(Path.DirectorySeparatorChar, '/'))
                .Order(StringComparer.Ordinal)
        ];
        Assert.Equal(expected.Keys.Order(StringComparer.Ordinal), actualFiles);

        foreach (KeyValuePair<string, byte[]> file in expected)
        {
            Assert.Equal(file.Value,
                File.ReadAllBytes(Path.Combine(DestinationDir, file.Key.Replace('/', Path.DirectorySeparatorChar))));
        }
    }

    //Waits up to 10 seconds for the condition
    public static async Task<bool> WaitUntil(Func<bool> condition)
    {
        DateTime deadline = DateTime.UtcNow + WaitTimeout;
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return true;
            }

            await Task.Delay(20);
        }

        return condition();
    }
}
