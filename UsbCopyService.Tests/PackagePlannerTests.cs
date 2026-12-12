using System.Collections.Generic;
using System.Linq;
using UsbCopyService.Jobs;

namespace UsbCopyService.Tests;

public sealed class PackagePlannerTests
{
    private static RemoteFileEntry Entry(string wirePath, long length)
    {
        int slashIndex = wirePath.LastIndexOf('/');
        return slashIndex < 0
            ? new RemoteFileEntry(null, wirePath, wirePath, length)
            : new RemoteFileEntry(wirePath[..slashIndex], wirePath[(slashIndex + 1)..], wirePath, length);
    }

    private static List<string> Describe(List<PlannedPackage> plan)
    {
        return
        [
            .. plan.Select(package =>
                $"{package.PackageType}:{string.Join(",", package.Files.Select(file => file.WirePath))}:{package.PartIndex}/{package.PartsTotal}")
        ];
    }

    //The walker now hands over files in a different order (folder files first, then subfolders); the plan must not change
    [Fact]
    public void Plan_DoesNotDependOnInputOrder()
    {
        // Arrange
        List<RemoteFileEntry> files =
        [
            Entry("b/small1.txt", 100),
            Entry("a/small2.txt", 200),
            Entry("medium.bin", 1500),
            Entry("big.bin", 5000)
        ];
        List<RemoteFileEntry> reversed = [.. Enumerable.Reverse(files)];

        // Act
        List<string> plan = Describe(PackagePlanner.Plan(files, 1000, 250, 2000));
        List<string> reversedPlan = Describe(PackagePlanner.Plan(reversed, 1000, 250, 2000));

        // Assert
        Assert.Equal(plan, reversedPlan);
        string[] expected =
        [
            "Archive:a/small2.txt:0/0",
            "Archive:b/small1.txt:0/0",
            "WholeFile:medium.bin:0/0",
            "FilePart:big.bin:0/3",
            "FilePart:big.bin:1/3",
            "FilePart:big.bin:2/3"
        ];
        Assert.Equal(expected, plan);
    }
}
