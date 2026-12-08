using System.Diagnostics;
using System.Text;
using BabelQueue;
using BabelQueue.Pulsar;
using DotPulsar;
using DotPulsar.Abstractions;
using Moq;
using Xunit;

namespace BabelQueue.Pulsar.Tests;

/// <summary>
/// ADR-0044 decision 2: with dead-lettering off every terminal drop is acknowledged and logged exactly once as a single
/// <c>key=value</c> record (<c>reason</c>, <c>meta_id</c>, <c>trace_id</c>, <c>queue</c>, <c>attempts</c>); <c>reason</c> is
/// <c>exhausted</c> (a failing handler, or a poison body on the bounded retry path), <c>unknown_urn</c> or
/// <c>dead_letter_disabled</c> (a version-gated delivery). meta_id / trace_id are empty when the body is not an envelope.
/// </summary>
public sealed class PulsarTerminalDropTests
{
    private const string Urn = "urn:babel:orders:created";
    private const string DropMarker = "terminal drop";

    /// <summary>Captures <see cref="Trace"/> warnings that carry <paramref name="filter"/> (other tests trace in parallel).</summary>
    private sealed class TraceCapture : TraceListener
    {
        private readonly string _filter;
        private readonly object _gate = new();
        private readonly List<string> _messages = new();

        public TraceCapture(string filter)
        {
            _filter = filter;
            Trace.Listeners.Add(this);
        }

        public IReadOnlyList<string> Messages
        {
            get { lock (_gate) { return _messages.ToList(); } }
        }

        public override void Write(string? message) => WriteLine(message);

        public override void WriteLine(string? message)
        {
            if (message is not null && message.Contains(_filter, StringComparison.Ordinal)
                && message.Contains(DropMarker, StringComparison.Ordinal))
            {
                lock (_gate) { _messages.Add(message); }
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Trace.Listeners.Remove(this);
            }

            base.Dispose(disposing);
        }
    }

    private static string UniqueQueue() => "drop-" + Guid.NewGuid().ToString("N")[..10];

    private static Mock<IMessage<byte[]>> Message(byte[] body, int redeliveryCount, string queue, IReadOnlyDictionary<string, string>? properties = null)
    {
        var message = new Mock<IMessage<byte[]>>();
        message.Setup(m => m.Value()).Returns(body);
        message.SetupGet(m => m.RedeliveryCount).Returns((uint)redeliveryCount);
        message.SetupGet(m => m.MessageId).Returns(new MessageId(0, 0, 0, 0, "persistent://public/default/" + queue));
        message.SetupGet(m => m.Properties).Returns(properties ?? new Dictionary<string, string>());
        return message;
    }

    private static Mock<IConsumer<byte[]>> ConsumerWith(IMessage<byte[]> message)
    {
        var consumer = TestConsumers.Shared();
        consumer.Setup(c => c.Receive(It.IsAny<CancellationToken>())).Returns(new ValueTask<IMessage<byte[]>>(message));
        return consumer;
    }

    private static void VerifyAcked(Mock<IConsumer<byte[]>> consumer, Times times) =>
        consumer.Verify(c => c.Acknowledge(It.IsAny<MessageId>(), It.IsAny<CancellationToken>()), times);

    private static (byte[] Body, Envelope Envelope) ValidBody(string queue)
    {
        var env = EnvelopeCodec.Make(Urn, new Dictionary<string, object?> { ["order_id"] = 1 }, queue, "trace-" + queue);
        return (Encoding.UTF8.GetBytes(EnvelopeCodec.Encode(env)), env);
    }

    private static void AssertRecord(string record, string reason, string metaId, string traceId, string queue, int attempts)
    {
        Assert.StartsWith("BabelQueue.Pulsar: terminal drop, no dead-letter producer is configured: ", record, StringComparison.Ordinal);
        Assert.Contains($"reason={reason} ", record, StringComparison.Ordinal);
        Assert.Contains($" meta_id={metaId} ", record, StringComparison.Ordinal);
        Assert.Contains($" trace_id={traceId} ", record, StringComparison.Ordinal);
        Assert.Contains($" queue={queue} ", record, StringComparison.Ordinal);
        Assert.EndsWith($" attempts={attempts}", record, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ExhaustedHandlerFailureIsDroppedAndLoggedOnceWithTheAdr0044Fields()
    {
        var queue = UniqueQueue();
        var (body, env) = ValidBody(queue);
        var consumer = ConsumerWith(Message(body, 2, queue).Object);
        using var capture = new TraceCapture(queue);
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => throw new InvalidOperationException("boom") };

        await new PulsarConsumer(consumer.Object, handlers).ReceiveAsync();

        VerifyAcked(consumer, Times.Once());
        AssertRecord(Assert.Single(capture.Messages), "exhausted", env.Meta!.Id!, env.TraceId!, queue, 3);
    }

    [Fact]
    public async Task UnknownUrnAtTheCapIsDroppedAndLoggedOnceWithTheUnknownUrnReason()
    {
        var queue = UniqueQueue();
        var (body, env) = ValidBody(queue);
        var consumer = ConsumerWith(Message(body, 2, queue).Object);
        using var capture = new TraceCapture(queue);

        await new PulsarConsumer(consumer.Object, new Dictionary<string, BabelHandler>()).ReceiveAsync();

        VerifyAcked(consumer, Times.Once());
        AssertRecord(Assert.Single(capture.Messages), "unknown_urn", env.Meta!.Id!, env.TraceId!, queue, 3);
    }

    [Fact]
    public async Task PoisonBodyOnTheBoundedRetryPathIsDroppedAtTheCapAndLoggedOnceAsExhaustedWithEmptyIds()
    {
        var queue = UniqueQueue();
        var consumer = ConsumerWith(Message(Encoding.UTF8.GetBytes("not json"), 2, queue).Object);
        using var capture = new TraceCapture(queue);

        await new PulsarConsumer(consumer.Object, new Dictionary<string, BabelHandler>()).ReceiveAsync();

        VerifyAcked(consumer, Times.Once());
        AssertRecord(Assert.Single(capture.Messages), "exhausted", string.Empty, string.Empty, queue, 3);
    }

    [Fact]
    public async Task VersionGatedDeliveryIsDroppedAndLoggedOnceAsDeadLetterDisabled()
    {
        var queue = UniqueQueue();
        var (body, _) = ValidBody(queue);
        var consumer = ConsumerWith(Message(body, 0, queue, new Dictionary<string, string> { ["bq-schema-version"] = "9" }).Object);
        using var capture = new TraceCapture(queue);

        await new PulsarConsumer(consumer.Object, new Dictionary<string, BabelHandler>()).ReceiveAsync();

        VerifyAcked(consumer, Times.Once());
        AssertRecord(Assert.Single(capture.Messages), "dead_letter_disabled", string.Empty, string.Empty, queue, 1);
    }

    [Fact]
    public async Task BelowTheCapNothingIsLogged()
    {
        var queue = UniqueQueue();
        var (body, _) = ValidBody(queue);
        var consumer = ConsumerWith(Message(body, 0, queue).Object);
        using var capture = new TraceCapture(queue);
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => throw new InvalidOperationException("boom") };

        await new PulsarConsumer(consumer.Object, handlers).ReceiveAsync();

        Assert.Empty(capture.Messages);
    }

    /// <summary>Fails only for records of its own queue, so parallel tests that trace are never disturbed.</summary>
    private sealed class ThrowingListener : TraceListener
    {
        private readonly string _filter;

        public ThrowingListener(string filter) => _filter = filter;

        public override void Write(string? message) => WriteLine(message);

        public override void WriteLine(string? message)
        {
            if (message is not null && message.Contains(_filter, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("sink down");
            }
        }
    }

    [Fact]
    public async Task AFailingTraceListenerNeverDisturbsTheAcknowledge()
    {
        var queue = UniqueQueue();
        var consumer = ConsumerWith(Message(Encoding.UTF8.GetBytes("not json"), 2, queue).Object);
        using var capture = new TraceCapture(queue);
        var throwing = new ThrowingListener(queue);
        Trace.Listeners.Add(throwing);
        try
        {
            await new PulsarConsumer(consumer.Object, new Dictionary<string, BabelHandler>()).ReceiveAsync();
        }
        finally
        {
            Trace.Listeners.Remove(throwing);
        }

        VerifyAcked(consumer, Times.Once());
    }
}
