<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use JardisSupport\Contract\Messaging\Exception\ConsumerException;
use PDO;
use PDOException;
use Throwable;

/**
 * Processes one event inside a worker transaction under a row lock (`handlerInTransaction`, PostgreSQL/MySQL).
 *
 * 1. The PDO must throw on errors (PDO::ERRMODE_EXCEPTION) — otherwise a failed statement would go unnoticed
 *    inside the transaction; ConsumerException.
 * 2. Fan-Out: the pending subscription row is created before the transaction begins.
 * 3. No transaction open → begin one and own it. An open transaction of the caller is used as it is and is
 *    never committed or rolled back here.
 * 4. Lock the row (re-read with all conditions, FOR UPDATE SKIP LOCKED). Not locked — gone, done, locked by
 *    another worker, or SQLSTATE 40001 (serialization failure / MySQL deadlock 1213) → skip, own transaction ends.
 * 5. Run the processing step (handler in its savepoint, then booking); commit the own transaction.
 * 6. Anything thrown → roll back the own transaction (if still open) and rethrow the cause.
 *
 * Returns false when the event was skipped.
 *
 * Limit with an open caller transaction: its locks are held until the caller ends it, and after a 40001 skip
 * a PostgreSQL caller transaction stays aborted — the next statement ends the loop with a ConsumerException.
 */
final class ClaimEvent
{
    private const SQLSTATE_SERIALIZATION_FAILURE = '40001';

    /**
     * @param Closure(int): bool $lockEvent
     * @param Closure(int, string): bool $lockGroupEvent
     * @param Closure(int, string): void $ensureSubscription
     */
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly Closure $lockEvent,
        private readonly Closure $lockGroupEvent,
        private readonly Closure $ensureSubscription,
    ) {
    }

    /**
     * @param string|null $group Consumer group (null = Point-to-Point)
     * @param Closure(): void $process
     * @throws ConsumerException if the PDO does not use PDO::ERRMODE_EXCEPTION
     */
    public function __invoke(int $eventId, ?string $group, Closure $process): bool
    {
        $pdo = $this->connection->getClient();

        if ($pdo->getAttribute(PDO::ATTR_ERRMODE) !== PDO::ERRMODE_EXCEPTION) {
            throw new ConsumerException(
                'handlerInTransaction requires PDO::ERRMODE_EXCEPTION on the database connection'
            );
        }

        if ($group !== null) {
            ($this->ensureSubscription)($eventId, $group);
        }

        $owned = !$pdo->inTransaction();
        if ($owned) {
            $pdo->beginTransaction();
        }

        try {
            if (!$this->lock($eventId, $group)) {
                $this->rollBackOwned($pdo, $owned);
                return false;
            }

            $process();
            $this->commitOwned($pdo, $owned);

            return true;
        } catch (Throwable $cause) {
            try {
                $this->rollBackOwned($pdo, $owned);
            } catch (Throwable) {
                // the cause is thrown on; a failing rollback ends with the connection anyway
            }

            throw $cause;
        }
    }

    private function lock(int $eventId, ?string $group): bool
    {
        try {
            return $group !== null
                ? ($this->lockGroupEvent)($eventId, $group)
                : ($this->lockEvent)($eventId);
        } catch (PDOException $e) {
            if ((string) $e->getCode() === self::SQLSTATE_SERIALIZATION_FAILURE) {
                return false;
            }

            throw $e;
        }
    }

    /**
     * A transaction the handler already ended (commit()/rollBack(), implicit commit) is not committed again.
     */
    private function commitOwned(PDO $pdo, bool $owned): void
    {
        if ($owned && $pdo->inTransaction()) {
            $pdo->commit();
        }
    }

    private function rollBackOwned(PDO $pdo, bool $owned): void
    {
        if ($owned && $pdo->inTransaction()) {
            $pdo->rollBack();
        }
    }
}
