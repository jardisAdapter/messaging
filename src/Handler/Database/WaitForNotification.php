<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;
use PDOException;
use Throwable;

/**
 * Runs the consume loop of one topic listening on its notification channel (PostgreSQL `LISTEN`/`NOTIFY`).
 *
 * `LISTEN` before the loop, so the first fetch already runs listening and no notification is lost between a
 * fetch and the wait; `UNLISTEN` of the same channel after the loop, also when the loop ends with an exception
 * (a failing `UNLISTEN` then does not hide that exception). The wait step between two rounds returns on the
 * first notification of the topic — at the latest after `pollingIntervalMs`, so an event stored without a
 * notification (another writer, a raw INSERT) is still found by polling. Queued notifications are drained, one
 * wake-up per wait.
 *
 * Notifications reach a session only outside a transaction. With a transaction open on the consumer's PDO when
 * the loop starts (the caller's), the loop runs with the polling wait step and the transaction stays untouched.
 *
 * PHP-API switch (not a dialect switch): PHP 8.4 added `Pdo\Pgsql::getNotify()` for connections created via
 * `PDO::connect()` / `new Pdo\Pgsql`; a plain `new PDO('pgsql:…')` has only the driver method
 * `PDO::pgsqlGetNotify()`, deprecated as of PHP 8.5 — its deprecation notice is caught here, locally.
 */
final class WaitForNotification
{
    /**
     * @param Closure(string): string $buildNotifyChannel Notification channel of a topic
     * @param Closure(string, Closure(Closure(): void): void): void $waitByPolling Loop with the polling wait step
     */
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
        private readonly Closure $buildNotifyChannel,
        private readonly Closure $waitByPolling,
    ) {
    }

    /**
     * @param Closure(Closure(): void): void $loop The consume loop; calls the wait step between two rounds
     * @throws PDOException if LISTEN or UNLISTEN fails
     */
    public function __invoke(string $topic, Closure $loop): void
    {
        $pdo = $this->connection->getClient();
        if ($pdo->inTransaction()) {
            ($this->waitByPolling)($topic, $loop);
            return;
        }

        $channel = ($this->buildNotifyChannel)($topic);
        $timeoutMs = max(0, $this->options->pollingIntervalMs);

        $pdo->exec("LISTEN {$channel}");
        try {
            $loop(function () use ($pdo, $timeoutMs): void {
                if ($this->nextNotification($pdo, $timeoutMs)) {
                    while ($this->nextNotification($pdo, 0)) {
                        // drain: one wake-up per wait
                    }
                }
            });
        } catch (Throwable $e) {
            try {
                $pdo->exec("UNLISTEN {$channel}");
            } catch (PDOException) {
                // the loop's exception is the one to report
            }
            throw $e;
        }
        $pdo->exec("UNLISTEN {$channel}");
    }

    /**
     * Waits up to $timeoutMs for one notification of a channel this session listens on.
     */
    private function nextNotification(PDO $pdo, int $timeoutMs): bool
    {
        if (class_exists(\Pdo\Pgsql::class, false) && $pdo instanceof \Pdo\Pgsql) {
            return $pdo->getNotify(PDO::FETCH_ASSOC, $timeoutMs) !== false;
        }

        set_error_handler(static fn (): bool => true, E_DEPRECATED);
        try {
            // driver method of pdo_pgsql; returns false when no notification arrived (the stub says array only)
            return !empty($pdo->pgsqlGetNotify(PDO::FETCH_ASSOC, $timeoutMs));
        } finally {
            restore_error_handler();
        }
    }
}
