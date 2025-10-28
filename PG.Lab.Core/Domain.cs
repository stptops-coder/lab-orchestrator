using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace PG.Lab.Core
{
    // --- Domain types ---
    public readonly record struct DeviceId(string Value);
    public readonly record struct ZoneId(string Value);
    public readonly record struct BarrierId(string Value);

    public sealed record Well(string Id);
    public sealed record ZoneRequest(DeviceId Device, ZoneId Zone, string Purpose);
    public sealed record Reservation(DeviceId Device, ZoneId Zone, string TicketId, DateTimeOffset ExpiresAt);

    public enum StepKind { PickUpTip, Aspirate, Dispense, Mix, Verify, EjectTip, Barrier }
    public enum StepAffinity { AnyDevice, SpecificDevice }

    public sealed record PipetteStep(
        StepKind Kind,
        Well? From,
        Well? To,
        double VolumeÂµl = 0,
        int? TipId = null,
        StepAffinity Affinity = StepAffinity.AnyDevice,
        DeviceId? TargetDevice = null,
        IReadOnlyList<ZoneId>? RequiredZones = null,
        BarrierId? Barrier = null
    );

    public sealed record PipettePlan(
        IReadOnlyList<PipetteStep> Steps,
        TimeSpan? StepTimeout = null,
        string? RunId = null
    );

    public sealed record OpResult(bool Success, string? ErrorCode = null);
    public sealed record SensorReading(bool Ok, double? Value = null);

    public sealed record RecoverAction(RecoverKind Kind, int? NewTipId = null);
    public enum RecoverKind { Retry, ChangeTipAndRetry, SkipStep, Abort }

    public sealed record RunResult(bool Success, string? Error = null);

    // --- Abstractions (Ports) ---
    public interface IPipetteController
    {
        Task<RunResult> ExecuteAsync(PipettePlan plan, CancellationToken ct);
    }

    public interface IHardwareAdapter
    {
        DeviceId Id { get; }
        Task<OpResult> PickUpTipAsync(int tipId, CancellationToken ct);
        Task<OpResult> AspirateAsync(Well from, double volumeÂµl, CancellationToken ct);
        Task<OpResult> DispenseAsync(Well to, double volumeÂµl, CancellationToken ct);
        Task<OpResult> MixAsync(Well target, CancellationToken ct);
        Task<OpResult> EjectTipAsync(int tipId, CancellationToken ct);
    }

    public interface ILiquidSensor
    {
        Task<SensorReading> VerifyAsync(Well target, CancellationToken ct);
    }

    public interface IRecoverStrategy
    {
        Task<RecoverAction> DecideAsync(PipetteStep failedStep, OpResult error, int attempt);
    }

    public interface IDeckCoordinator
    {
        Task<Reservation> AcquireAsync(ZoneRequest req, CancellationToken ct);
        Task ReleaseAsync(Reservation res, CancellationToken ct);
        bool Conflicts(ZoneId a, ZoneId b);
    }

    public interface IMultiDeviceOrchestrator
    {
        Task<RunResult> ExecuteAsync(
            PipettePlan plan,
            IReadOnlyDictionary<DeviceId, IHardwareAdapter> devices,
            IDeckCoordinator deck,
            IRecoverStrategy recover,
            CancellationToken ct);
    }

    // Event sink for observability
    public interface IRunEventSink
    {
        Task OnStepStarted(string runId, PipetteStep step, DeviceId device);
        Task OnStepCompleted(string runId, PipetteStep step, DeviceId device, OpResult result, TimeSpan duration);
        Task OnBarrierReached(string runId, BarrierId barrier, DeviceId device);
    }

    // Message bus abstraction (RabbitMQ-ready: implement this over AMQP)
    public interface IMessageBus
    {
        Task PublishAsync<T>(string topic, T message, CancellationToken ct = default);
        IDisposable Subscribe<T>(string topic, Func<T, Task> handler);
    }
}
