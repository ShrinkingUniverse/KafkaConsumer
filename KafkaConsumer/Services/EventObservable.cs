using KafkaConsumer.Models;

namespace KafkaConsumer.Services;
public class EventObservable : IObservable<UserEvent>, IObserver<UserEvent>
{
    private readonly List<IObserver<UserEvent>> _observers = new();

    public IDisposable Subscribe(IObserver<UserEvent> observer)
    {
        if (!_observers.Contains(observer))
            _observers.Add(observer);

        return new Unsubscriber(_observers, observer);
    }

    public void Publish(UserEvent userEvent)
    {
        foreach (var observer in _observers)
            observer.OnNext(userEvent);
    }

    // IObserver<UserEvent> implementation
    public void OnNext(UserEvent value) => Publish(value);
    public void OnError(Exception error) { Console.WriteLine($"[Observer Error] {error.Message}"); }
    public void OnCompleted() { Console.WriteLine("[Observer] Completed"); }

    private class Unsubscriber : IDisposable
    {
        private readonly List<IObserver<UserEvent>> _observers;
        private readonly IObserver<UserEvent> _observer;

        public Unsubscriber(List<IObserver<UserEvent>> observers, IObserver<UserEvent> observer)
        {
            _observers = observers;
            _observer = observer;
        }

        public void Dispose()
        {
            if (_observer != null && _observers.Contains(_observer))
                _observers.Remove(_observer);
        }
    }
}