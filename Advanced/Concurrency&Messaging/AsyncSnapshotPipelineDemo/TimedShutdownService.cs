using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace AsyncSnapshotPipelineDemo;

/// <summary>
/// 定时停机信号：RunSeconds 到期后调用 IHostApplicationLifetime.StopApplication()，
/// 模拟外部停机信号（等价 Ctrl+C / SIGTERM / K8s preStop），用于演示优雅停机全链路。
/// RunSeconds = 0 时不自动停机，由 Ctrl+C 触发同样的停机流程。
/// </summary>
public sealed class TimedShutdownService(
    IOptions<PipelineOptions> options,
    IHostApplicationLifetime lifetime,
    ILogger<TimedShutdownService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var runSeconds = options.Value.RunSeconds;
        if (runSeconds <= 0)
        {
            logger.LogInformation("RunSeconds=0：不限运行时长，等待 Ctrl+C 停机");
            return;
        }

        logger.LogInformation("演示将在 {Seconds} 秒后自动触发停机信号", runSeconds);

        try
        {
            await Task.Delay(TimeSpan.FromSeconds(runSeconds), stoppingToken);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        logger.LogInformation("触发停机信号（模拟 Ctrl+C / SIGTERM），开始优雅停机");
        lifetime.StopApplication();
    }
}
