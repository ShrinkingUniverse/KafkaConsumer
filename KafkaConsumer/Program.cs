using KafkaConsumer.Services;

var storage = new DataStorage();
var observer = new EventObserver(storage);
var observable = new EventObservable();

var cts = new CancellationTokenSource();

Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;

    cts.Cancel();
};

// No need to call Dispose() manually
using (observable.Subscribe(observer))
{
    var consumer = new KafkaConsumer.Services.KafkaConsumer(observable);

    await consumer.StartAsync(cts.Token);
}
