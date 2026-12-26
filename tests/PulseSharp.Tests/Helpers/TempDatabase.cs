using Microsoft.Data.Sqlite;

namespace PulseSharp.Tests;

internal sealed class TempDatabase : IDisposable
{
    public TempDatabase()
    {
        Directory.CreateDirectory(Path.GetDirectoryName(FilePath)!);
    }

    public string FilePath { get; } = Path.Combine(Path.GetTempPath(), "pulsesharp-tests", $"{Guid.NewGuid():N}.db");

    public string ConnectionString => $"Data Source={FilePath};Pooling=False";

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();

        foreach (var file in new[] { FilePath, FilePath + "-wal", FilePath + "-shm" })
        {
            if (File.Exists(file))
            {
                File.Delete(file);
            }
        }
    }
}
