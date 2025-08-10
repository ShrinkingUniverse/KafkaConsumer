using KafkaConsumer.Models;
using KafkaConsumer.Services;
using NUnit.Framework;

[TestFixture]
public class EventObservableTests
{
    [Test]
    public void Publish_ShouldNotifySubscribers()
    {
        // Arrange
        var observable = new EventObservable();
        var receivedEvents = new List<UserEvent>();
        var observer = new LambdaObserver<UserEvent>(receivedEvents.Add);
        observable.Subscribe(observer);

        var testEvent = new UserEvent
        {
            UserId = 42,
            EventType = "Login",
            Timestamp = DateTime.UtcNow,
            Data = new Dictionary<string, string> { { "ip", "127.0.0.1" } }
        };

        // Act
        observable.Publish(testEvent);

        // Assert
        // check only one event received
        Assert.AreEqual(1, receivedEvents.Count);
        Assert.AreEqual(42, receivedEvents[0].UserId);
        Assert.AreEqual("Login", receivedEvents[0].EventType);
    }

    [Test]
    public void Publish_MultipleEvents_ShouldNotifyInOrder()
    {
        // Arrange
        var observable = new EventObservable();
        var receivedEvents = new List<UserEvent>();
        var observer = new LambdaObserver<UserEvent>(receivedEvents.Add);
        observable.Subscribe(observer);

        var event1 = new UserEvent { UserId = 1, EventType = "Login", Timestamp = DateTime.UtcNow };
        var event2 = new UserEvent { UserId = 2, EventType = "Logout", Timestamp = DateTime.UtcNow };

        // Act
        observable.Publish(event1);
        observable.Publish(event2);

        // Assert
        Assert.AreEqual(2, receivedEvents.Count);
        Assert.AreEqual(1, receivedEvents[0].UserId);
        Assert.AreEqual("Login", receivedEvents[0].EventType);
        Assert.AreEqual(2, receivedEvents[1].UserId);
        Assert.AreEqual("Logout", receivedEvents[1].EventType);
    }

    public class LambdaObserver<T> : IObserver<T>
    {
        private readonly Action<T> _onNext;
        private readonly Action<Exception> _onError;
        private readonly Action _onCompleted;

        public LambdaObserver(Action<T> onNext,
                               Action<Exception> onError = null,
                               Action onCompleted = null)
        {
            _onNext = onNext ?? (_ => { });
            _onError = onError ?? (_ => { });
            _onCompleted = onCompleted ?? (() => { });
        }

        public void OnNext(T value) => _onNext(value);
        public void OnError(Exception error) => _onError(error);
        public void OnCompleted() => _onCompleted();
    }
}