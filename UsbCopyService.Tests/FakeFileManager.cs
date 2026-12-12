using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading.Tasks;
using ConnectionTools.ConnectTools;
using Microsoft.Extensions.Logging.Abstractions;
using ToolsManagement.FileManagersMain;

namespace UsbCopyService.Tests;

//Source tree built in memory for RemoteTreeWalker and StagingPipeline tests.
//Reading a folder can be held back (BlockFolder) or fail (FailFolder) to test concurrency
//and error propagation. The tree is built before the test runs and is only read afterwards
public sealed class FakeFileManager : FileManager
{
    private static readonly TimeSpan GateTimeout = TimeSpan.FromSeconds(30);

    private readonly Dictionary<string, Exception> _failures = new(StringComparer.Ordinal);
    private readonly Dictionary<string, List<MyFileInfo>> _files = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TaskCompletionSource> _gates = new(StringComparer.Ordinal);
    private readonly Dictionary<string, List<string>> _subFolders = new(StringComparer.Ordinal);

    public FakeFileManager() : base(false, NullLogger.Instance, null)
    {
        EnsureFolder(string.Empty);
    }

    public override char DirectorySeparatorChar => '/';

    //Event log: "list:{folder}" for every read; tests may add their own events
    public ConcurrentQueue<string> Events { get; } = new();

    //Adds a file by its full path ('/' separated); intermediate folders are created on the way
    public void AddFile(string path, long length = 10)
    {
        int slashIndex = path.LastIndexOf('/');
        string folder = slashIndex < 0 ? string.Empty : path[..slashIndex];
        EnsureFolder(folder);
        _files[folder].Add(new MyFileInfo(path[(slashIndex + 1)..], length));
    }

    //Reading the folder waits until the returned gate completes
    public TaskCompletionSource BlockFolder(string path)
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _gates[path] = gate;
        return gate;
    }

    public void FailFolder(string path, Exception exception)
    {
        _failures[path] = exception;
    }

    public override DirectoryEntries GetDirectoryEntries(string? afterRootPath)
    {
        string folder = afterRootPath ?? string.Empty;
        Events.Enqueue("list:" + folder);

        if (_gates.TryGetValue(folder, out TaskCompletionSource? gate) && !gate.Task.Wait(GateTimeout))
        {
            throw new TimeoutException($"Folder {folder} was not released");
        }

        if (_failures.TryGetValue(folder, out Exception? failure))
        {
            throw failure;
        }

        return new DirectoryEntries([.. _subFolders[folder]], [.. _files[folder]]);
    }

    private void EnsureFolder(string path)
    {
        if (_files.ContainsKey(path))
        {
            return;
        }

        _files[path] = [];
        _subFolders[path] = [];
        if (path.Length == 0)
        {
            return;
        }

        int slashIndex = path.LastIndexOf('/');
        string parent = slashIndex < 0 ? string.Empty : path[..slashIndex];
        EnsureFolder(parent);
        _subFolders[parent].Add(path[(slashIndex + 1)..]);
    }
}
