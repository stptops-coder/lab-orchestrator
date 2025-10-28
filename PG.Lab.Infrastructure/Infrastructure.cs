using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PG.Lab.Core;

namespace PG.Lab.Infrastructure
{
    // Simple in-memory message bus; swap with RabbitMQ by implementing IMessageBus over AMQP.
    public sealed class InMemoryMessageBus : IMessageBus
    {
        private readonly ConcurrentDictionary<string, List<Func<object, Task>>> _subs = new();

        public IDisposable Subscribe<T>(string topic, Func<T, Task> handler)
        {
            var list = _subs.GetOrAdd(topic, _ => new List<Func<object, Task>>());
            Func<object, Task> wrapper = (obj) => handler((T)obj);
            lock (list) list.Add(wrapper);
            return new Unsubscriber(list, wrapper);
        }
        private sealed class Unsubscriber : IDisposable
        {
            private readonly List<Func<object, Task>> _list; private readonly Func<object, Task> _h;
            public Unsubscriber(List<Func<object, Task>> list, Func<object, Task> h) { _list = list; _h = h; }
            public void Dispose() { lock (_list) _list.Remove(_h); }
        }

        public async Task PublishAsync<T>(string topic, T message, CancellationToken ct = default)
        {
            if (!_subs.TryGetValue(topic, out var list)) return;
            List<Func<object, Task>> copy;
            lock (list) copy = list.ToList();
            foreach (var h in copy)
            {
                ct.ThrowIfCancellationRequested();
                await h(message);
            }
        }
    }

    // Deck coordinator with simple zone locks per (device,zone).
    public sealed class SimpleDeckCoordinator : IDeckCoordinator
    {
        private readonly ConcurrentDictionary<(string Dev, string Zone), SemaphoreSlim> _locks = new();

        public bool Conflicts(ZoneId a, ZoneId b) => a.Value == b.Value; // simple: same zone conflicts

        public async Task<Reservation> AcquireAsync(ZoneRequest req, CancellationToken ct)
        {
            var key = (req.Device.Value, req.Zone.Value);
            var sem = _locks.GetOrAdd(key, _ => new SemaphoreSlim(1,1));
            await sem.WaitAsync(ct);
            return new Reservation(req.Device, req.Zone, Guid.NewGuid().ToString("N"), DateTimeOffset.UtcNow.AddMinutes(5));
        }

        public Task ReleaseAsync(Reservation res, CancellationToken ct)
        {
            var key = (res.Device.Value, res.Zone.Value);
            if (_locks.TryGetValue(key, out var sem)) sem.Release();
            return Task.CompletedTask;
        }
    }

    // Simulated hardware adapter (always succeeds with small delays).
    public sealed class SimHardwareAdapter : IHardwareAdapter
    {
        public DeviceId Id { get; }
        private readonly Random _rng = new Random();

        public SimHardwareAdapter(DeviceId id) => Id = id;

        public async Task<OpResult> PickUpTipAsync(int tipId, CancellationToken ct)
        {
            await Task.Delay(60, ct);
            return new OpResult(true);
        }

        public async Task<OpResult> AspirateAsync(Well from, double volumeÂµl, CancellationToken ct)
        {
            await Task.Delay(80, ct);
            // Example intermittent failure (very low probability):
            if (_rng.NextDouble() < 0.02) return new OpResult(false, "LLD_FAIL");
            return new OpResult(true);
        }

        public async Task<OpResult> DispenseAsync(Well to, double volumeÂµl, CancellationToken ct)
        {
            await Task.Delay(80, ct);
            if (_rng.NextDouble() < 0.01) return new OpResult(false, "TIMEOUT");
            return new OpResult(true);
        }

        public async Task<OpResult> MixAsync(Well target, CancellationToken ct)
        {
            await Task.Delay(50, ct);
            return new OpResult(true);
        }

        public async Task<OpResult> EjectTipAsync(int tipId, CancellationToken ct)
        {
            await Task.Delay(40, ct);
            return new OpResult(true);
        }
    }

    // Simple recovery: retry once; LLD_FAIL -> change tip and retry; else abort.
    public sealed class SimpleRecoverStrategy : IRecoverStrategy
    {
        public Task<RecoverAction> DecideAsync(PipetteStep failedStep, OpResult error, int attempt)
        {
            if (attempt >= 1) // we do at most one extra try
                return Task.FromResult(new RecoverAction(RecoverKind.Abort));

            if (error.ErrorCode == "LLD_FAIL")
                return Task.FromResult(new RecoverAction(RecoverKind.ChangeTipAndRetry, (failedStep.TipId ?? 0) + 1));

            if (error.ErrorCode == "TIMEOUT")
                return Task.FromResult(new RecoverAction(RecoverKind.Retry));

            return Task.FromResult(new RecoverAction(RecoverKind.Abort));
        }
    }

    // Multi-device orchestrator (sequential demo; zone locks + timeouts + simple recovery).
    public sealed class MultiDeviceOrchestrator : IMultiDeviceOrchestrator
    {
        private readonly IRunEventSink? _events;
        public MultiDeviceOrchestrator(IRunEventSink? events = null) => _events = events;

        public async Task<RunResult> ExecuteAsync(
            PipettePlan plan,
            IReadOnlyDictionary<DeviceId, IHardwareAdapter> devices,
            IDeckCoordinator deck,
            IRecoverStrategy recover,
            CancellationToken ct)
        {
            var runId = plan.RunId ?? Guid.NewGuid().ToString("N");

            foreach (var step in plan.Steps)
            {
                ct.ThrowIfCancellationRequested();
                using var stepCts = plan.StepTimeout is { } to
                    ? CancellationTokenSource.CreateLinkedTokenSource(ct)
                    : null;
                if (plan.StepTimeout is { } timeout)
                    stepCts!.CancelAfter(timeout);
                var sct = stepCts?.Token ?? ct;

                var device = ResolveDevice(step, devices);
                var reservations = new List<Reservation>();
                var sw = Stopwatch.StartNew();

                try
                {
                    // Acquire deck zones (simple lock per zone)
                    if (step.RequiredZones is { Count: > 0 })
                    {
                        foreach (var z in step.RequiredZones)
                            reservations.Add(await deck.AcquireAsync(new ZoneRequest(device.Id, z, step.Kind.ToString()), sct));
                    }

                    if (_events is not null) await _events.OnStepStarted(runId, step, device.Id);

                    var result = await ExecuteStepAsync(device, step, sct);
                    if (!result.Success)
                    {
                        var action = await recover.DecideAsync(step, result, attempt: 0);
                        if (action.Kind is RecoverKind.ChangeTipAndRetry)
                        {
                            var newStep = step with { TipId = action.NewTipId ?? step.TipId };
                            result = await ExecuteStepAsync(device, newStep, sct);
                        }
                        else if (action.Kind is RecoverKind.Retry)
                        {
                            result = await ExecuteStepAsync(device, step, sct);
                        }

                        if (!result.Success || action.Kind is RecoverKind.Abort)
                            return new RunResult(false, result.ErrorCode ?? "error");
                        // SkipStep just continues
                    }

                    sw.Stop();
                    if (_events is not null) await _events.OnStepCompleted(runId, step, device.Id, new OpResult(true), sw.Elapsed);

                    if (_events is not null && step.Kind == StepKind.Barrier && step.Barrier is BarrierId b)
                        await _events.OnBarrierReached(runId, b, device.Id);
                }
                finally
                {
                    foreach (var r in reservations)
                        await deck.ReleaseAsync(r, CancellationToken.None);
                }
            }

            return new RunResult(true);
        }

        private static IHardwareAdapter ResolveDevice(PipetteStep step, IReadOnlyDictionary<DeviceId, IHardwareAdapter> devices)
        {
            if (step.TargetDevice is DeviceId td && devices.TryGetValue(td, out var ad))
                return ad;
            return devices.Values.First(); // fallback
        }

        private static Task<OpResult> ExecuteStepAsync(IHardwareAdapter device, PipetteStep step, CancellationToken ct) =>
            step.Kind switch
            {
                StepKind.PickUpTip => step.TipId is int tip
                    ? device.PickUpTipAsync(tip, ct) : Task.FromResult(new OpResult(false, "NO_TIP")),
                StepKind.Aspirate => step.From is not null
                    ? device.AspirateAsync(step.From, step.VolumeÂµl, ct) : Task.FromResult(new OpResult(false, "NO_SOURCE")),
                StepKind.Dispense => step.To is not null
                    ? device.DispenseAsync(step.To, step.VolumeÂµl, ct) : Task.FromResult(new OpResult(false, "NO_TARGET")),
                StepKind.Mix => (step.To ?? step.From) is Well w
                    ? device.MixAsync(w, ct) : Task.FromResult(new OpResult(false, "NO_TARGET")),
                StepKind.Verify => Task.FromResult(new OpResult(true)), // sensor stubbed out
                StepKind.EjectTip => step.TipId is int tip2
                    ? device.EjectTipAsync(tip2, ct) : Task.FromResult(new OpResult(false, "NO_TIP")),
                StepKind.Barrier => Task.FromResult(new OpResult(true)),
                _ => Task.FromResult(new OpResult(false, "UNKNOWN_STEP"))
            };
    }
}
