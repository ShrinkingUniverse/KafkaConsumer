namespace KafkaConsumer.Models
{
    public class UserEvent
    {
        public int UserId { get; set; }
        public string EventType { get; set; } = "";
        public DateTime Timestamp { get; set; }
        public required Dictionary<string, string> Data { get; set; }
    }
}
