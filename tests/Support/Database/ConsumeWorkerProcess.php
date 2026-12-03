<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Support\Database;

use RuntimeException;

/**
 * One consume-worker.php child process: start, read its stdout lines, signal it, collect exit code and stderr.
 *
 * Started like in DatabaseConcurrentConsumersTest: array form of proc_open, Xdebug off, stderr into a temp file.
 */
final class ConsumeWorkerProcess
{
    private const SCRIPT = __DIR__ . '/consume-worker.php';

    /**
     * @param resource $process
     * @param array<int, resource> $pipes
     */
    private function __construct(
        public readonly string $name,
        private $process,
        private array $pipes,
        private readonly string $stderrFile,
    ) {
    }

    /**
     * @param array<string, mixed> $config consume-worker.php config; 'worker' is set to $name
     */
    public static function start(string $name, array $config): self
    {
        $stderrFile = tempnam(sys_get_temp_dir(), 'consume-worker-');
        if (!is_string($stderrFile)) {
            throw new RuntimeException('tempnam failed');
        }
        $config['worker'] = $name;

        // Compose sets XDEBUG_MODE=debug, which overrides xdebug.mode — switch both off for the workers.
        $env = getenv();
        $env['XDEBUG_MODE'] = 'off';

        $process = proc_open(
            [PHP_BINARY, '-d', 'xdebug.mode=off', self::SCRIPT, json_encode($config, JSON_THROW_ON_ERROR)],
            [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['file', $stderrFile, 'w']],
            $pipes,
            null,
            $env
        );
        if (!is_resource($process)) {
            throw new RuntimeException('proc_open failed for consume-worker.php');
        }

        return new self($name, $process, $pipes, $stderrFile);
    }

    /**
     * Waits for the next stdout line starting with $prefix; returns the line (trimmed) or null at the deadline/EOF.
     */
    public function awaitLine(string $prefix, float $deadline): ?string
    {
        $stdout = $this->pipes[1];
        while (microtime(true) < $deadline) {
            $read = [$stdout];
            $write = $except = null;
            if (stream_select($read, $write, $except, 0, 100_000) === 1) {
                $line = fgets($stdout);
                if ($line === false) {
                    return null;
                }
                if (str_starts_with(trim($line), $prefix)) {
                    return trim($line);
                }
            }
        }

        return null;
    }

    public function isRunning(): bool
    {
        return proc_get_status($this->process)['running'];
    }

    public function signal(int $signal): void
    {
        proc_terminate($this->process, $signal);
    }

    /**
     * @return int exit code, -signal when killed by a signal, PHP_INT_MIN when still running at the deadline
     */
    public function awaitExit(float $deadline): int
    {
        while (microtime(true) < $deadline) {
            $status = proc_get_status($this->process);
            if (!$status['running']) {
                return $status['signaled'] ? -$status['termsig'] : $status['exitcode'];
            }
            usleep(20_000);
        }

        return PHP_INT_MIN;
    }

    public function stderr(): string
    {
        $err = is_file($this->stderrFile) ? trim((string) file_get_contents($this->stderrFile)) : '';

        return "[stderr {$this->name}] " . ($err === '' ? '(empty)' : $err) . "\n";
    }

    /**
     * Kills a still running process and releases pipes and temp file.
     */
    public function close(): void
    {
        if ($this->isRunning()) {
            proc_terminate($this->process, SIGKILL);
        }
        foreach ($this->pipes as $pipe) {
            if (is_resource($pipe)) {
                fclose($pipe);
            }
        }
        proc_close($this->process);
        if (is_file($this->stderrFile)) {
            unlink($this->stderrFile);
        }
    }
}
