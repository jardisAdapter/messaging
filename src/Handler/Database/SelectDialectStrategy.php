<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use JardisAdapter\Messaging\Data\DatabaseDialect;
use JardisAdapter\Messaging\Data\DialectCapabilities;

/**
 * Selects the dialect-specific building blocks — the one branch over the dialect and the
 * `handlerInTransaction` option.
 *
 * - Upserts: MySQL/MariaDB `INSERT ... ON DUPLICATE KEY UPDATE`,
 *   PostgreSQL/SQLite `INSERT ... ON CONFLICT ... DO UPDATE`
 * - claim/isolate: with the option on PostgreSQL/MySQL the worker transaction (ClaimEvent,
 *   IsolateHandler); without it on PostgreSQL/MySQL a session lock and no worker transaction
 *   (ClaimAdvisoryLock / ClaimNamedLock, GuardHandlerTransaction); always on SQLite pass-through
 *   and identity
 * - wait/notify: PostgreSQL LISTEN/NOTIFY (WaitForNotification, InsertEventAndNotify); MySQL/MariaDB and
 *   SQLite polling and a plain INSERT (WaitByPolling, InsertEvent) — with and without the option alike
 */
final class SelectDialectStrategy
{
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    public function __invoke(DatabaseDialect $dialect): DialectCapabilities
    {
        $table = $this->options->subscriptionTable;
        $insert = "INSERT INTO {$table} (event_id, consumer_group, processed_at, attempts, last_error) ";

        $duplicateKeyUpsert = $insert
            . "VALUES (:event_id, :group, :processed_at, :attempts, :error) "
            . "ON DUPLICATE KEY UPDATE processed_at = VALUES(processed_at), "
            . "attempts = VALUES(attempts), last_error = VALUES(last_error)";
        $duplicateKeyAttempt = $insert
            . "VALUES (:event_id, :group, NULL, 1, :error) "
            . "ON DUPLICATE KEY UPDATE attempts = attempts + 1, last_error = VALUES(last_error)";
        $conflictUpsert = $insert
            . "VALUES (:event_id, :group, :processed_at, :attempts, :error) "
            . "ON CONFLICT(event_id, consumer_group) DO UPDATE SET "
            . "processed_at = excluded.processed_at, attempts = excluded.attempts, "
            . "last_error = excluded.last_error";
        $conflictAttempt = $insert
            . "VALUES (:event_id, :group, NULL, 1, :error) "
            . "ON CONFLICT(event_id, consumer_group) DO UPDATE SET "
            . "attempts = {$table}.attempts + 1, last_error = excluded.last_error";
        $pending = "(event_id, consumer_group, processed_at, attempts, last_error) "
            . "VALUES (:event_id, :group, NULL, 0, NULL)";

        $inTransaction = $this->options->handlerInTransaction;
        $passThrough = static function (int $eventId, ?string $group, Closure $process): bool {
            $process();
            return true;
        };
        $identity = static fn (Closure $handler): ?string => $handler();
        $waitByPolling = (new WaitByPolling($this->options))->__invoke(...);
        $insertEvent = (new InsertEvent($this->connection, $this->options))->__invoke(...);
        [$waitForNotification, $insertEventAndNotify] = $this->listenNotify($waitByPolling);

        return match (true) {
            $dialect === DatabaseDialect::Mysql && $inTransaction => new DialectCapabilities(
                $duplicateKeyUpsert,
                $duplicateKeyAttempt,
                $this->claimInTransaction("INSERT IGNORE INTO {$table} {$pending}"),
                $this->isolateInSavepoint(),
                $waitByPolling,
                $insertEvent,
            ),
            $dialect === DatabaseDialect::Pgsql && $inTransaction => new DialectCapabilities(
                $conflictUpsert,
                $conflictAttempt,
                $this->claimInTransaction(
                    "INSERT INTO {$table} {$pending} ON CONFLICT(event_id, consumer_group) DO NOTHING"
                ),
                $this->isolateInSavepoint(),
                $waitForNotification,
                $insertEventAndNotify,
            ),
            $dialect === DatabaseDialect::Mysql => new DialectCapabilities(
                $duplicateKeyUpsert,
                $duplicateKeyAttempt,
                (new ClaimNamedLock($this->connection, $this->options, ...$this->pendingChecks()))->__invoke(...),
                $this->guardHandlerTransaction(),
                $waitByPolling,
                $insertEvent,
            ),
            $dialect === DatabaseDialect::Pgsql => new DialectCapabilities(
                $conflictUpsert,
                $conflictAttempt,
                (new ClaimAdvisoryLock($this->connection, $this->options, ...$this->pendingChecks()))->__invoke(...),
                $this->guardHandlerTransaction(),
                $waitForNotification,
                $insertEventAndNotify,
            ),
            $dialect === DatabaseDialect::Sqlite => new DialectCapabilities(
                $conflictUpsert,
                $conflictAttempt,
                $passThrough,
                $identity,
                $waitByPolling,
                $insertEvent,
            ),
        };
    }

    /**
     * @param Closure(string, Closure(Closure(): void): void): void $waitByPolling
     * @return array{0: Closure(string, Closure(Closure(): void): void): void, 1: Closure(string, string): bool}
     */
    private function listenNotify(Closure $waitByPolling): array
    {
        $buildNotifyChannel = (new BuildNotifyChannel($this->options))->__invoke(...);

        return [
            (new WaitForNotification(
                $this->connection,
                $this->options,
                $buildNotifyChannel,
                $waitByPolling,
            ))->__invoke(...),
            (new InsertEventAndNotify($this->connection, $this->options, $buildNotifyChannel))->__invoke(...),
        ];
    }

    /**
     * @return Closure(int, ?string, Closure(): void): bool
     */
    private function claimInTransaction(string $ensureSubscriptionSql): Closure
    {
        return (new ClaimEvent(
            $this->connection,
            (new LockEvent($this->connection, $this->options))->__invoke(...),
            (new LockGroupEvent($this->connection, $this->options))->__invoke(...),
            (new EnsureSubscription($this->connection, $ensureSubscriptionSql))->__invoke(...),
        ))->__invoke(...);
    }

    /**
     * @return array{0: Closure(int): bool, 1: Closure(int, string): bool}
     */
    private function pendingChecks(): array
    {
        return [
            (new IsEventPending($this->connection, $this->options))->__invoke(...),
            (new IsGroupEventPending($this->connection, $this->options))->__invoke(...),
        ];
    }

    /**
     * @return Closure(Closure(): ?string): ?string
     */
    private function guardHandlerTransaction(): Closure
    {
        return (new GuardHandlerTransaction($this->connection))->__invoke(...);
    }

    /**
     * @return Closure(Closure(): ?string): ?string
     */
    private function isolateInSavepoint(): Closure
    {
        return (new IsolateHandler(
            $this->connection,
            (new Savepoint($this->connection))->__invoke(...),
        ))->__invoke(...);
    }
}
