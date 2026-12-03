<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use JardisAdapter\Messaging\Data\DialectCapabilities;
use JardisSupport\Contract\Messaging\Exception\ConsumerException;

/**
 * Processes one fetched event — the one flow for every database.
 *
 * `claim` wraps the whole event (worker transaction and row lock, session lock, or pass-through), `isolate`
 * wraps only the handler call (savepoint, open-transaction guard, or identity); both come from
 * DialectCapabilities. Inside: call the handler, then book the outcome — mark processed, or count a failed
 * attempt (`attempts` + 1, `last_error`). A failed handler concerns this event only; the loop goes on.
 * Database errors while marking propagate as PDOException.
 *
 * Returns whether the handler ran (false: the event was skipped).
 */
final class ProcessEvent
{
    /**
     * @param Closure(callable, mixed, array<string, mixed>): ?string $invokeHandler
     * @param Closure(int): void $markEventProcessed
     * @param Closure(string, int, string): void $markGroupEventProcessed
     * @param Closure(string, int, ?string, string): void $recordFailedAttempt
     */
    public function __construct(
        private readonly Closure $invokeHandler,
        private readonly Closure $markEventProcessed,
        private readonly Closure $markGroupEventProcessed,
        private readonly Closure $recordFailedAttempt,
    ) {
    }

    /**
     * @param array<string, mixed> $event
     * @param string|null $group Consumer group (null = Point-to-Point)
     * @throws ConsumerException If the failed attempt cannot be recorded
     */
    public function __invoke(
        array $event,
        callable $callback,
        ?string $group,
        DialectCapabilities $capabilities,
    ): bool {
        $eventId = (int) $event['id'];

        $metadata = [
            'id' => $eventId,
            'topic' => $event['topic'],
            'created_at' => $event['created_at'],
            'attempts' => (int) $event['attempts'],
            'transport' => 'database',
        ];

        if ($group !== null) {
            $metadata['group'] = $group;
        }

        $handler = fn (): ?string => ($this->invokeHandler)($callback, $event['payload'], $metadata);

        return ($capabilities->claim)(
            $eventId,
            $group,
            function () use ($handler, $eventId, $group, $capabilities): void {
                $error = ($capabilities->isolate)($handler);

                if ($error !== null) {
                    ($this->recordFailedAttempt)($capabilities->attemptUpsertSql, $eventId, $group, $error);
                    return;
                }

                $group !== null
                    ? ($this->markGroupEventProcessed)($capabilities->subscriptionUpsertSql, $eventId, $group)
                    : ($this->markEventProcessed)($eventId);
            }
        );
    }
}
