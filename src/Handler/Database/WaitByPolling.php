<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;

/**
 * Runs the consume loop with a wait step that sleeps `pollingIntervalMs` (MySQL/MariaDB, SQLite).
 */
final class WaitByPolling
{
    public function __construct(
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    /**
     * @param string $topic Topic of the loop (unused: polling waits the same for every topic)
     * @param Closure(Closure(): void): void $loop The consume loop; calls the wait step between two rounds
     */
    public function __invoke(string $topic, Closure $loop): void
    {
        $intervalUs = max(0, $this->options->pollingIntervalMs) * 1000;

        $loop(static function () use ($intervalUs): void {
            usleep($intervalUs);
        });
    }
}
