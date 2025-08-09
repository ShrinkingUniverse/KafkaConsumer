using System.Collections.Concurrent;
using System.Text.Json;
using Npgsql;

public class DataStorage
{
    private readonly string? _postgresConn;

    public DataStorage()
    {
        _postgresConn = Environment.GetEnvironmentVariable("POSTGRES_CONNECTION_STRING");
    }

    public void SaveStats(ConcurrentDictionary<(int userId, string eventType), int> stats)
    {
        if (!string.IsNullOrEmpty(_postgresConn))
            SaveToPostgres(stats);
        else
            SaveToJson(stats);
    }

    private void SaveToPostgres(ConcurrentDictionary<(int userId, string eventType), int> stats)
    {
        using var conn = new NpgsqlConnection(_postgresConn);
        conn.Open();

        foreach (var ((userId, eventType), count) in stats)
        {
            var cmd = new NpgsqlCommand(@"
                INSERT INTO user_event_stats (user_id, event_type, count)
                VALUES (@userId, @eventType, @count)
                ON CONFLICT (user_id, event_type)
                DO UPDATE SET count = EXCLUDED.count;
            ", conn);

            cmd.Parameters.AddWithValue("userId", userId);
            cmd.Parameters.AddWithValue("eventType", eventType);
            cmd.Parameters.AddWithValue("count", count);
            cmd.ExecuteNonQuery();
        }
    }

    private void SaveToJson(ConcurrentDictionary<(int userId, string eventType), int> stats)
    {
        var result = stats.Select(kv => new
        {
            userId = kv.Key.userId,
            eventType = kv.Key.eventType,
            count = kv.Value
        });

        var json = JsonSerializer.Serialize(result, new JsonSerializerOptions { WriteIndented = true });
        File.WriteAllText("user_event_stats.json", json);
    }
}