<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Connection\DatabaseConnectionInterface;
use PDO;

/**
 * Processes one event under a PostgreSQL session lock, without a transaction (`handlerInTransaction` off).
 *
 * 1. `pg_try_advisory_lock(scope, event)`, not waiting. Keys: `scope` = CRC32 of "table|group" (Point-to-Point:
 *    empty group), `event` = event id folded to 32 bits (low XOR high word), both as signed int4. Not got → skip.
 *    A foreign key with the same value only makes an event wait for a later round, never runs it twice.
 * 2. Re-read the event by primary key with all fetch conditions; no longer pending → skip.
 * 3. Run the processing step (handler, then booking in autocommit).
 * 4. Finally: release the lock only when no transaction is open. Inside a (caller's) transaction the booking
 *    is not yet visible to other sessions — releasing would let a second worker run the event again — so the
 *    lock is held until the session ends.
 *
 * Returns false when the event was skipped.
 */
final class ClaimAdvisoryLock
{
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
        $keys = [
            'scope' => $this->int4(crc32($this->options->table . '|' . ($group ?? ''))),
            'event' => $this->int4(($eventId & 0xFFFFFFFF) ^ (($eventId >> 32) & 0xFFFFFFFF)),
        ];

        if (!$this->lockStatement($pdo, 'pg_try_advisory_lock', $keys)) {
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
                $this->lockStatement($pdo, 'pg_advisory_unlock', $keys);
            }
        }
    }

    /**
     * @param 'pg_try_advisory_lock'|'pg_advisory_unlock' $function
     * @param array{scope: int, event: int} $keys
     * @return bool true when the lock was got (pg_try_advisory_lock) or released (pg_advisory_unlock)
     */
    private function lockStatement(PDO $pdo, string $function, array $keys): bool
    {
        $stmt = $pdo->prepare(
            "SELECT CASE WHEN {$function}(CAST(:scope AS integer), CAST(:event AS integer)) THEN 1 ELSE 0 END"
        );
        $stmt->bindValue('scope', $keys['scope'], PDO::PARAM_INT);
        $stmt->bindValue('event', $keys['event'], PDO::PARAM_INT);
        $stmt->execute();

        return (int) $stmt->fetchColumn() === 1;
    }

    /**
     * Unsigned 32-bit value → signed int4.
     */
    private function int4(int $value): int
    {
        return $value >= 0x80000000 ? $value - 0x100000000 : $value;
    }
}
