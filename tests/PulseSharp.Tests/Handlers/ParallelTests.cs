using System.Collections.Concurrent;

namespace PulseSharp.Tests;

public sealed class ParallelTests
{
    [Fact]
    public async Task HandlesSeveralStreamsAtTheSameTime()
    {
        var gauge = new ConcurrencyGauge();
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.Advanced.MaxParallelStreams = 4;
            pulse.On<SaleCompleted>("slow", async (_, _, ct) => await gauge.Measure(TimeSpan.FromMilliseconds(100), ct));
        });

        for (var stream = 0; stream < 8; stream++)
        {
            await host.Pulse.Emit(new SaleStream($"{stream}"), new SaleCompleted(stream));
        }

        await Eventually.True(() => gauge.Finished == 8, "all eight streams are handled");
        Assert.InRange(gauge.Highest, 2, 4);
    }

    [Fact]
    public async Task HandlesOneStreamAtATimeWhenParallelismIsOne()
    {
        var gauge = new ConcurrencyGauge();
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.Advanced.MaxParallelStreams = 1;
            pulse.On<SaleCompleted>("slow", async (_, _, ct) => await gauge.Measure(TimeSpan.FromMilliseconds(20), ct));
        });

        for (var stream = 0; stream < 5; stream++)
        {
            await host.Pulse.Emit(new SaleStream($"{stream}"), new SaleCompleted(stream));
        }

        await Eventually.True(() => gauge.Finished == 5, "all five streams are handled");
        Assert.Equal(1, gauge.Highest);
    }

    [Fact]
    public async Task KeepsTheOrderOfEachStreamWhileStreamsRunInParallel()
    {
        var received = new ConcurrentQueue<(string Stream, int Number)>();
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.Advanced.MaxParallelStreams = 4;
            pulse.On<SaleCompleted>("recorder", async (sale, context, ct) =>
            {
                await Task.Delay(sale.Number % 3, ct);
                received.Enqueue((context.Stream, sale.Number));
            });
        });

        for (var number = 0; number < 40; number++)
        {
            await host.Pulse.Emit(new SaleStream($"{number % 4}"), new SaleCompleted(number));
        }

        await Eventually.True(() => received.Count == 40, "all events are received");
        foreach (var stream in received.GroupBy(item => item.Stream))
        {
            var numbers = stream.Select(item => item.Number).ToList();
            Assert.Equal(numbers.Order(), numbers);
        }
    }

    private sealed class ConcurrencyGauge
    {
        private readonly Counter _running = new();
        private readonly Counter _finished = new();
        private readonly ConcurrentQueue<int> _atTheSameTime = new();

        public int Highest => _atTheSameTime.Max();

        public int Finished => _finished.Value;

        public async Task Measure(TimeSpan duration, CancellationToken cancellationToken)
        {
            _atTheSameTime.Enqueue(_running.Increment());

            await Task.Delay(duration, cancellationToken);

            _running.Decrement();
            _finished.Increment();
        }
    }
}
