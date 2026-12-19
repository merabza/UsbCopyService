using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using ConnectionTools.ConnectTools;
using SystemTools.SystemToolsShared;
using ToolsManagement.FileManagersMain;

namespace UsbCopyService.Jobs;

//წყაროს (FTP ან დისკი) ხის რეკურსიული დათვალიერება UsbCopy-ს წესებით:
//გამორიცხვის მასკები, '#'/'@' საქაღალდეების გამოტოვება, თარიღიანი ჯგუფებიდან მხოლოდ უახლესის შერჩევა.
//შერჩეული ფაილი მაშინვე გადაეცემა onFileSelected-ს, რომ მისმა ჩამოტვირთვამ დათვალიერების დასრულებას არ დაელოდოს
public sealed class RemoteTreeWalker
{
    private const string TimestampMask = "yyyyMMddHHmmssfffffff";

    private readonly string[] _excludes;
    private readonly HashSet<string> _existingFiles;
    private readonly FileManager _fileManager;
    private readonly StagingProgress _progress;

    //რეგისტრისადმი მგრძნობიარე წყაროზე (მაგ. Linux FTP) შეიძლება არსებობდეს ფაილები, რომელთა გზაც მხოლოდ რეგისტრით
    //განსხვავდება. Windows-ზე ისინი ერთსა და იმავე ფაილში ჩაიწერებოდა (ერთდროული ჩამოტვირთვები ერთმანეთს
    //დაეჯახებოდა, კლიენტთან კი ერთი მეორეს გადაეწერებოდა), ამიტომ მხოლოდ პირველი შეირჩევა
    private readonly List<FailedFile> _conflictingFiles = [];
    private readonly Dictionary<string, string> _selectedWirePaths = new(StringComparer.OrdinalIgnoreCase);

    // ReSharper disable once ConvertToPrimaryConstructor
    public RemoteTreeWalker(FileManager fileManager, string[] excludes, HashSet<string> existingFiles,
        StagingProgress progress)
    {
        _fileManager = fileManager;
        _excludes = excludes;
        _existingFiles = existingFiles;
        _progress = progress;
    }

    public async Task<WalkResult> CollectAsync(Func<RemoteFileEntry, CancellationToken, ValueTask> onFileSelected,
        CancellationToken cancellationToken = default)
    {
        List<RemoteFileEntry> files = [];
        var skippedExisting = 0;
        await ProcessFolder(files, null, onFileSelected, () => skippedExisting++, cancellationToken);
        return new WalkResult(files, skippedExisting, _conflictingFiles);
    }

    private async Task ProcessFolder(List<RemoteFileEntry> files, string? afterRootPath,
        Func<RemoteFileEntry, CancellationToken, ValueTask> onFileSelected, Action onSkippedExisting,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        DirectoryEntries directoryEntries = ReadFolder(afterRootPath);
        _progress.FolderScanned();

        //ჯერ ამ საქაღალდის ფაილები გაიცემა და მერე ხდება ქვესაქაღალდეებში ჩასვლა, რომ ჩამოტვირთვა რაც შეიძლება ადრე დაიწყოს.
        //რიგი გეგმაზე არ მოქმედებს — PackagePlanner ფაილებს WirePath-ით ალაგებს
        List<MyFileInfo> folderFiles =
        [
            .. directoryEntries.Files.Where(file =>
                !NeedExclude(_fileManager.PathCombine(afterRootPath, file.FileName)))
        ];

        foreach (MyFileInfo fileInfo in SelectFiles(folderFiles))
        {
            //FileManager-ის შუალედური (.dwn) ფაილები წყვეტის ნარჩენებია და წყაროს ფაილებად არ ითვლება
            if (fileInfo.FileName.EndsWith("." + CopyJob.DownloadTempExtension, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string wirePath = ToWirePath(afterRootPath, fileInfo.FileName);
            if (_existingFiles.Contains(wirePath))
            {
                onSkippedExisting();
                continue;
            }

            if (!_selectedWirePaths.TryAdd(wirePath, wirePath))
            {
                _conflictingFiles.Add(new FailedFile(wirePath,
                    $"its path differs only by letter case from {_selectedWirePaths[wirePath]}"));
                continue;
            }

            var entry = new RemoteFileEntry(afterRootPath, fileInfo.FileName, wirePath, fileInfo.FileLength);
            files.Add(entry);
            _progress.FileFound(entry.FileLength);
            await onFileSelected(entry, cancellationToken);
        }

        foreach (string folderName in directoryEntries.FolderNames.OrderBy(o => o, StringComparer.Ordinal))
        {
            string folderAfterRootFullName = _fileManager.PathCombine(afterRootPath, folderName);
            if (NeedExclude(folderAfterRootFullName))
            {
                continue;
            }

            //სპეციალური სიმბოლოებიანი საქაღალდეები არ კოპირდება (როგორც UsbCopy-შია)
            if (folderName.Contains('#') || folderName.Contains('@'))
            {
                continue;
            }

            await ProcessFolder(files, folderAfterRootFullName, onFileSelected, onSkippedExisting, cancellationToken);
        }
    }

    //საქაღალდე ერთი წაკითხვით; წაკითხვის შეცდომა სამუშაოს აჩერებს — ჩუმად გამოტოვებული საქაღალდე ბექაპიდან ფაილებს დაკარგავდა
    private DirectoryEntries ReadFolder(string? afterRootPath)
    {
        try
        {
            return _fileManager.GetDirectoryEntries(afterRootPath);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            throw new UsbCopyJobException($"Cannot read source folder {afterRootPath ?? "(root)"}: {e.Message}", e);
        }
    }

    //თარიღიანი ბექაპ-ფაილების ჯგუფებიდან მხოლოდ უახლესი ფაილი შეირჩევა, დანარჩენები უცვლელად გადმოდის
    private static List<MyFileInfo> SelectFiles(List<MyFileInfo> folderFiles)
    {
        List<MyFileInfo> result = [];
        Dictionary<string, List<(MyFileInfo FileInfo, DateTime FileDateTime)>> fileByPatterns =
            new(StringComparer.Ordinal);

        foreach (MyFileInfo fileInfo in folderFiles)
        {
            (DateTime dateTimeByDigits, string? pattern) =
                fileInfo.FileName.GetDateTimeAndPatternByDigits(TimestampMask);

            if (pattern is null)
            {
                result.Add(fileInfo);
                continue;
            }

            if (!fileByPatterns.TryGetValue(pattern, out List<(MyFileInfo FileInfo, DateTime FileDateTime)>? value))
            {
                value = [];
                fileByPatterns.Add(pattern, value);
            }

            value.Add((fileInfo, dateTimeByDigits));
        }

        foreach (KeyValuePair<string, List<(MyFileInfo FileInfo, DateTime FileDateTime)>> kvp in fileByPatterns.OrderBy(
                     k => k.Key, StringComparer.Ordinal))
        {
            result.Add(kvp.Value.OrderByDescending(o => o.FileDateTime).First().FileInfo);
        }

        return result;
    }

    private bool NeedExclude(string name)
    {
        return _excludes.Length > 0 && _excludes.Any(name.FitsMask);
    }

    private string ToWirePath(string? afterRootPath, string fileName)
    {
        string full = _fileManager.PathCombine(afterRootPath, fileName);
        return full.Replace(_fileManager.DirectorySeparatorChar, '/');
    }
}
