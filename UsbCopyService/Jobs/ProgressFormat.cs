using System;
using System.Globalization;

namespace UsbCopyService.Jobs;

//პროგრესის შეტყობინებებში ზომის, ხანგრძლივობისა და სიჩქარის ადამიანისთვის წასაკითხი ჩაწერა
public static class ProgressFormat
{
    private static readonly string[] ByteUnits = ["KB", "MB", "GB", "TB"];

    public static string Bytes(long bytes)
    {
        if (bytes < 1024)
        {
            return bytes.ToString(CultureInfo.InvariantCulture) + " B";
        }

        double value = bytes;
        int unitIndex = -1;
        while (value >= 1024 && unitIndex < ByteUnits.Length - 1)
        {
            value /= 1024;
            unitIndex++;
        }

        return value.ToString("0.0", CultureInfo.InvariantCulture) + " " + ByteUnits[unitIndex];
    }

    public static string Duration(TimeSpan duration)
    {
        return string.Create(CultureInfo.InvariantCulture,
            $"{(int)duration.TotalHours:D2}:{duration.Minutes:D2}:{duration.Seconds:D2}");
    }

    public static string Speed(long bytes, TimeSpan duration)
    {
        return duration.TotalSeconds > 0 ? Bytes((long)(bytes / duration.TotalSeconds)) + "/s" : "-";
    }
}
