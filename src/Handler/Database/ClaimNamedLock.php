<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Processes one event under a MySQL/MariaDB session lock, without a transaction (`handlerInTransaction` off).
 *
 * 1. `GET_LOCK(name, 0)`, not waiting. Name = `jm_` + MD5 of "database|table|group|event id" (Point-to-Point:
 *    empty group), built in SQL with `DATABASE()` — 35 characters, below the limit of 64. Not got → skip.
 *    The name is read back with the lock, so the release does not depend on the default database later.
 * 2. Re-read the event by primary key with all fetch conditions; no longer pending → skip.
 * 3. Run the processing step (handler, then booking in autocommit).
 * 4. Finally: release the lock only when no transaction is open. Inside a (caller's) transaction the booking
 *    is not yet visible to other sessions — releasing would let a second worker run the event again — so the
 *    lock is held until the session ends.
 *
 * Returns false when the event was skipped.
 */
final class ClaimNamedLock
{
    private const ACQUIRE_SQL = "SELECT GET_LOCK(n, 0), n FROM (SELECT CONCAT('jm_', "
        . "MD5(CONCAT_WS('|', DATABASE(), :scope_table, :scope_group, :event_id))) AS n) AS lock_name";

    /**
     * @param Closure(int): bool $isEventPending
     * @param Closure(int, string): bool $isGroupEventPending
     */
    public function __construct(
        private readonly DatabaseConnectionInterface $connection,
        private readonly DatabaseTransportOptions $options,
        private readonly Closure $isEventPending,
        private readonly Closure $isGroupEventPending,
    ) {
    }

    /**
     * @param string|null $group Consumer group (null = Point-to-Point)
     * @param Closure(): void $process
     */
    public function __invoke(int $eventId, ?string $group, Closure $process): bool
    {
        $pdo = $this->connection->getClient();

        $name = $this->acquire($pdo, $eventId, $group);
        if ($name === null) {
            return false;
        }

        try {
            $pending = $group !== null
                ? ($this->isGroupEventPending)($eventId, $group)
                : ($this->isEventPending)($eventId);
            if (!$pending) {
                return false;
            }

            $process();

            return true;
        } finally {
            if (!$pdo->inTransaction()) {
                $release = $pdo->prepare('SELECT RELEASE_LOCK(:name)');
                $release->bindValue('name', $name, PDO::PARAM_STR);
                $release->execute();
            }
        }
    }

    /**
     * @return string|null the lock name when the lock was got, null otherwise
     */
    private function acquire(PDO $pdo, int $eventId, ?string $group): ?string
    {
        $stmt = $pdo->prepare(self::ACQUIRE_SQL);
        $stmt->bindValue('scope_table', $this->options->table, PDO::PARAM_STR);
        $stmt->bindValue('scope_group', $group ?? '', PDO::PARAM_STR);
        $stmt->bindValue('event_id', $eventId, PDO::PARAM_INT);
        $stmt->execute();
        $row = $stmt->fetch(PDO::FETCH_NUM);

        return is_array($row) && (int) $row[0] === 1 ? (string) $row[1] : null;
    }
}
