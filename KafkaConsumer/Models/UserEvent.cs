namespace KafkaConsumer.Models
{
    public class UserEvent
    {
        public int UserId { get; set; }
        public string EventType { get; set; } = "";
        public DateTime Timestamp { get; set; }
        public Dictionary<string, string> Data { get; set; } = new();
    }
}
