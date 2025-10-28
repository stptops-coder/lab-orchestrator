using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PG.Lab.Core;
using PG.Lab.Infrastructure;
using Xunit;

namespace PG.Lab.Tests
{
    public class OrchestratorTests
    {
        [Fact]
        public async Task HappyPath_Succeeds()
        {
            var plan = BuildPlan(includeBarrier: false, stepTimeoutMs: 1000);
            var devices = new Dictionary<DeviceId, IHardwareAdapter>
            {
                [new DeviceId("STAR")] = new AlwaysOkAdapter(new DeviceId("STAR"))
            };

            var orchestrator = new MultiDeviceOrchestrator(new NullSink());
            var result = await orchestrator.ExecuteAsync(
                plan, devices, new SimpleDeckCoordinator(), new SimpleRecoverStrategy(), CancellationToken.None);

            Assert.True(result.Success);
        }

        [Fact]
        public async Task LLD_Fail_FirstAspirate_Retry_Succeeds()
        {
            var adapter = new FailFirstAspirateAdapter(new DeviceId("STAR"));
            var devices = new Dictionary<DeviceId, IHardwareAdapter> { [adapter.Id] = adapter };
            var plan = BuildPlan(includeBarrier: false, stepTimeoutMs: 1000);

            var result = await new MultiDeviceOrchestrator(new NullSink()).ExecuteAsync(
                plan, devices, new SimpleDeckCoordinator(), new SimpleRecoverStrategy(), CancellationToken.None);

            Assert.True(adapter.FailInjected); // sicher, dass der Fail wirklich aufgetreten ist
            Assert.True(result.Success);
        }

        [Fact]
        public async Task Barrier_Raises_Event()
        {
            var sink = new TestSink();
            var plan = BuildPlan(includeBarrier: true, stepTimeoutMs: 1000);
            var devices = new Dictionary<DeviceId, IHardwareAdapter>
            {
                [new DeviceId("STAR")] = new AlwaysOkAdapter(new DeviceId("STAR"))
            };

            var result = await new MultiDeviceOrchestrator(sink).ExecuteAsync(
                plan, devices, new SimpleDeckCoordinator(), new SimpleRecoverStrategy(), CancellationToken.None);

            Assert.True(result.Success);
            Assert.Contains(sink.Barriers, b => b.Value == "X");
        }

        [Fact]
        public async Task StepTimeout_Cancels_Operation()
        {
            var devices = new Dictionary<DeviceId, IHardwareAdapter>
            {
                [new DeviceId("STAR")] = new SlowAdapter(new DeviceId("STAR"), delayMs: 500)
            };
            // Sehr kleines Step-Timeout -> sollte canceln
            var plan = BuildPlan(includeBarrier: false, stepTimeoutMs: 10);

            await Assert.ThrowsAsync<TaskCanceledException>(async () =>
            {
                await new MultiDeviceOrchestrator(new NullSink()).ExecuteAsync(
                    plan, devices, new SimpleDeckCoordinator(), new SimpleRecoverStrategy(), CancellationToken.None);
            });
        }

        // ---------- Helpers ----------

        private static PipettePlan BuildPlan(bool includeBarrier, int stepTimeoutMs)
        {
            var A1 = new Well("A1");
            var B1 = new Well("B1");
            var arm = new ZoneId("ArmPath");
            var barrier = new BarrierId("X");

            var steps = new List<PipetteStep>
            {
                new PipetteStep(StepKind.PickUpTip, null, null, 0, 12, StepAffinity.SpecificDevice, new DeviceId("STAR"), new[]{ arm }),
                new PipetteStep(StepKind.Aspirate,  A1,   null, 50, 12, StepAffinity.SpecificDevice, new DeviceId("STAR"), new[]{ arm }),
                new PipetteStep(StepKind.Dispense,  null, B1,   50, 12, StepAffinity.SpecificDevice, new DeviceId("STAR"), new[]{ arm }),
                new PipetteStep(StepKind.Verify,    null, B1,    0, 12, StepAffinity.SpecificDevice, new DeviceId("STAR")),
                new PipetteStep(StepKind.EjectTip,  null, null,  0, 12, StepAffinity.SpecificDevice, new DeviceId("STAR")),
            };

            if (includeBarrier)
            {
                steps.Insert(3, new PipetteStep(
                    StepKind.Barrier, null, null, 0, null,
                    StepAffinity.AnyDevice, null, null, barrier));
            }

            return new PipettePlan(steps, StepTimeout: TimeSpan.FromMilliseconds(stepTimeoutMs), RunId: Guid.NewGuid().ToString("N"));
        }

        // ---------- Test doubles ----------

        private sealed class NullSink : IRunEventSink
        {
            public Task OnStepStarted(string runId, PipetteStep step, DeviceId device) => Task.CompletedTask;
            public Task OnStepCompleted(string runId, PipetteStep step, DeviceId device, OpResult result, TimeSpan duration) => Task.CompletedTask;
            public Task OnBarrierReached(string runId, BarrierId barrier, DeviceId device) => Task.CompletedTask;
        }

        private sealed class TestSink : IRunEventSink
        {
            public readonly List<BarrierId> Barriers = new();
            public Task OnStepStarted(string runId, PipetteStep step, DeviceId device) => Task.CompletedTask;
            public Task OnStepCompleted(string runId, PipetteStep step, DeviceId device, OpResult result, TimeSpan duration) => Task.CompletedTask;
            public Task OnBarrierReached(string runId, BarrierId barrier, DeviceId device)
            {
                Barriers.Add(barrier);
                return Task.CompletedTask;
            }
        }

        private sealed class AlwaysOkAdapter : IHardwareAdapter
        {
            public DeviceId Id { get; }
            public AlwaysOkAdapter(DeviceId id) => Id = id;
            public Task<OpResult> PickUpTipAsync(int tipId, CancellationToken ct) => Task.FromResult(new OpResult(true));
            public Task<OpResult> AspirateAsync(Well from, double volumeµl, CancellationToken ct) => Task.FromResult(new OpResult(true));
            public Task<OpResult> DispenseAsync(Well to, double volumeµl, CancellationToken ct) => Task.FromResult(new OpResult(true));
            public Task<OpResult> MixAsync(Well target, CancellationToken ct) => Task.FromResult(new OpResult(true));
            public Task<OpResult> EjectTipAsync(int tipId, CancellationToken ct) => Task.FromResult(new OpResult(true));
        }

        private sealed class FailFirstAspirateAdapter : IHardwareAdapter
        {
            public DeviceId Id { get; }
            private bool _failedOnce = false;
            public bool FailInjected => _failedOnce;
            public FailFirstAspirateAdapter(DeviceId id) => Id = id;

            public Task<OpResult> PickUpTipAsync(int tipId, CancellationToken ct) => Task.FromResult(new OpResult(true));
            public Task<OpResult> AspirateAsync(Well from, double volumeµl, CancellationToken ct)
            {
                if (!_failedOnce)
                {
                    _failedOnce = true;
                    return Task.FromResult(new OpResult(false, "LLD_FAIL"));
                }
                return Task.FromResult(new OpResult(true));
            }
            public Task<OpResult> DispenseAsync(Well to, double volumeµl, CancellationToken ct) => Task.FromResult(new OpResult(true));
            public Task<OpResult> MixAsync(Well target, CancellationToken ct) => Task.FromResult(new OpResult(true));
            public Task<OpResult> EjectTipAsync(int tipId, CancellationToken ct) => Task.FromResult(new OpResult(true));
        }

        private sealed class SlowAdapter : IHardwareAdapter
        {
            public DeviceId Id { get; }
            private readonly int _delayMs;
            public SlowAdapter(DeviceId id, int delayMs) { Id = id; _delayMs = delayMs; }

            public Task<OpResult> PickUpTipAsync(int tipId, CancellationToken ct) => DelayOk(ct);
            public Task<OpResult> AspirateAsync(Well from, double volumeµl, CancellationToken ct) => DelayOk(ct);
            public Task<OpResult> DispenseAsync(Well to, double volumeµl, CancellationToken ct) => DelayOk(ct);
            public Task<OpResult> MixAsync(Well target, CancellationToken ct) => DelayOk(ct);
            public Task<OpResult> EjectTipAsync(int tipId, CancellationToken ct) => DelayOk(ct);

            private async Task<OpResult> DelayOk(CancellationToken ct)
            {
                await Task.Delay(_delayMs, ct); // respektiert StepTimeout/Cancellation
                return new OpResult(true);
            }
        }
    }
}
