using KafkaConsumer.Models;
using System.Collections.Concurrent;

namespace KafkaConsumer.Services;
public class EventObserver : IObserver<UserEvent>
{
    private readonly ConcurrentDictionary<(int userId, string eventType), int> _counts = new();
    private readonly DataStorage _storage;

    public EventObserver(DataStorage storage)
    {
        _storage = storage;
    }

    public void OnNext(UserEvent userEvent)
    {
        var key = (userEvent.UserId, userEvent.EventType);
        _counts.AddOrUpdate(key, 1, (_, current) => current + 1);

        // Save the data
        _storage.SaveStats(_counts);
    }

    public void OnError(Exception error)
    {
        Console.WriteLine($"[Observer Error] {error.Message}");
    }

    public void OnCompleted()
    {
        Console.WriteLine("[Observer] Completed");
    }
}