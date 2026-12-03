<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisSupport\Contract\Messaging\Exception\ConsumerException;
use PDOException;

/**
 * Records a failed handler attempt (attempts + 1, last_error) — Point-to-Point or Fan-Out.
 *
 * If the attempt cannot be recorded, continuing would hand the same event to the handler
 * again without counting it — the maxAttempts bound would no longer hold. The loop therefore
 * ends with a ConsumerException that names both the database error and the handler error.
 */
final class RecordFailedAttempt
{
    /**
     * @param Closure(int, string): void $incrementEventAttempts
     * @param Closure(string, int, string, string): void $incrementGroupAttempts
     */
    public function __construct(
        private readonly Closure $incrementEventAttempts,
        private readonly Closure $incrementGroupAttempts,
    ) {
    }

    /**
     * @param string|null $group Consumer group (null = Point-to-Point)
     * @throws ConsumerException
     */
    public function __invoke(string $attemptUpsertSql, int $eventId, ?string $group, string $error): void
    {
        try {
            $group !== null
                ? ($this->incrementGroupAttempts)($attemptUpsertSql, $eventId, $group, $error)
                : ($this->incrementEventAttempts)($eventId, $error);
        } catch (PDOException $e) {
            throw new ConsumerException(
                "Failed to record failed attempt for event {$eventId}: {$e->getMessage()} "
                . "(handler error: {$error})",
                previous: $e
            );
        }
    }
}
