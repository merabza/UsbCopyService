using System;
using System.Collections.Concurrent;
using System.Linq;
using Microsoft.Extensions.Logging;

namespace UsbCopyService.Tests;

//Logger that treats every level as enabled and keeps the entries, to verify logged behavior
public sealed class RecordingLogger<T> : ILogger<T>
{
    public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull
    {
        return null;
    }

    public bool IsEnabled(LogLevel logLevel)
    {
        return true;
    }

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        Entries.Enqueue((logLevel, formatter(state, exception)));
    }

    public bool Contains(LogLevel level, string fragment)
    {
        return Entries.Any(entry =>
            entry.Level == level && entry.Message.Contains(fragment, StringComparison.Ordinal));
    }
}
