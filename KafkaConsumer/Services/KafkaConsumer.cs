using Confluent.Kafka;
using KafkaConsumer.Models;
using System.Text.Json;

namespace KafkaConsumer.Services
{
    public class KafkaConsumer
    {
        private readonly string _topic;
        private readonly string _groupId;
        private readonly string _bootstrapServers;
        private readonly IObserver<UserEvent> _observer;

        public KafkaConsumer(IObserver<UserEvent> observer)
        {
            _topic = Environment.GetEnvironmentVariable("KAFKA_TOPIC") ?? "user-events";
            _groupId = Environment.GetEnvironmentVariable("KAFKA_GROUP_ID") ?? "default-group";
            _bootstrapServers = Environment.GetEnvironmentVariable("KAFKA_BOOTSTRAP_SERVERS") ?? "localhost:9092";
            _observer = observer;
        }

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = _bootstrapServers,
                GroupId = _groupId,
                AutoOffsetReset = AutoOffsetReset.Earliest
            };

            using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
            consumer.Subscribe(_topic);

            await Task.Run(() =>
            {
                try
                {
                    while (!cancellationToken.IsCancellationRequested)
                    {
                        try
                        {
                            var result = consumer.Consume(cancellationToken);
                            var userEvent = JsonSerializer.Deserialize<UserEvent>(result.Message.Value);
                            if (userEvent != null)
                            {
                                _observer.OnNext(userEvent);
                            }
                        }
                        catch (Exception ex)
                        {
                            Console.WriteLine($"[KafkaConsumer] Error: {ex.Message}");
                        }
                    }
                }
                finally
                {
                    consumer.Close();
                }
            }, cancellationToken);
        }
    }
}
