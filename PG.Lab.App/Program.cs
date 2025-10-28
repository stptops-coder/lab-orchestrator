using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PG.Lab.Core;
using PG.Lab.Infrastructure;

namespace PG.Lab.App
{
    public sealed class ConsoleRunEventSink : IRunEventSink
    {
        public Task OnStepStarted(string runId, PipetteStep step, DeviceId device)
        {
            Console.WriteLine($"[START] run={runId} device={device.Value} step={step.Kind} tip={step.TipId} from={step.From?.Id} to={step.To?.Id}");
            return Task.CompletedTask;
        }

        public Task OnStepCompleted(string runId, PipetteStep step, DeviceId device, OpResult result, TimeSpan duration)
        {
            Console.WriteLine($"[DONE ] run={runId} device={device.Value} step={step.Kind} ok={result.Success} dur={duration.TotalMilliseconds:F0}ms");
            return Task.CompletedTask;
        }

        public Task OnBarrierReached(string runId, BarrierId barrier, DeviceId device)
        {
            Console.WriteLine($"[BAR  ] run={runId} barrier={barrier.Value} device={device.Value}");
            return Task.CompletedTask;
        }
    }

    internal static class Program
    {
        static async Task<int> Main(string[] args)
        {
            var runId = Guid.NewGuid().ToString("N");
            var plan = BuildDemoPlan(runId);

            var devices = new Dictionary<DeviceId, IHardwareAdapter>
            {
                [new DeviceId("STAR")] = new SimHardwareAdapter(new DeviceId("STAR")),
                [new DeviceId("VANTAGE")] = new SimHardwareAdapter(new DeviceId("VANTAGE"))
            };

            var deck = new SimpleDeckCoordinator();
            var recover = new SimpleRecoverStrategy();
            var sink = new ConsoleRunEventSink();
            var orchestrator = new MultiDeviceOrchestrator(sink);

            using var cts = new CancellationTokenSource();
            Console.WriteLine("=== PG.Lab Demo - Multi-Device Sequencer ===");

            var result = await orchestrator.ExecuteAsync(plan, devices, deck, recover, cts.Token);

            Console.WriteLine(result.Success
                ? "RESULT: SUCCESS"
                : $"RESULT: FAIL ({result.Error})");

            Console.WriteLine("Press any key to exit...");
            Console.ReadKey();
            return result.Success ? 0 : 1;
        }

        private static PipettePlan BuildDemoPlan(string runId)
        {
            var A1 = new Well("A1");
            var B1 = new Well("B1");
            var barrier = new BarrierId("X");
            var arm = new ZoneId("ArmPath");

            var steps = new List<PipetteStep>
{
    // Device STAR sequence
    new PipetteStep(StepKind.PickUpTip, null,  null, 0, 12, StepAffinity.SpecificDevice, new DeviceId("STAR"),    new[]{ arm }),
    new PipetteStep(StepKind.Aspirate,  A1,    null, 50,12, StepAffinity.SpecificDevice, new DeviceId("STAR"),    new[]{ arm }),
    new PipetteStep(StepKind.Dispense,  null,  B1,   50,12, StepAffinity.SpecificDevice, new DeviceId("STAR"),    new[]{ arm }),
    new PipetteStep(StepKind.Verify,    null,  B1,   0, 12, StepAffinity.SpecificDevice, new DeviceId("STAR")),
    new PipetteStep(StepKind.EjectTip,  null,  null, 0, 12, StepAffinity.SpecificDevice, new DeviceId("STAR")),

    // Synchronization barrier (demo)
    new PipetteStep(StepKind.Barrier,   null,  null, 0, null, StepAffinity.AnyDevice,     null,                    null, barrier),

    // Device VANTAGE sequence
    new PipetteStep(StepKind.PickUpTip, null,  null, 0, 21, StepAffinity.SpecificDevice, new DeviceId("VANTAGE"), new[]{ arm }),
    new PipetteStep(StepKind.Mix,       null,  B1,   0, 21, StepAffinity.SpecificDevice, new DeviceId("VANTAGE"), new[]{ arm }),
    new PipetteStep(StepKind.EjectTip,  null,  null, 0, 21, StepAffinity.SpecificDevice, new DeviceId("VANTAGE"))
};
            return new PipettePlan(steps, StepTimeout: TimeSpan.FromSeconds(2), RunId: runId);
        }
    }
}
