<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Closure;
use DateTimeImmutable;

/**
 * Marks an event as processed for a consumer group (Fan-Out).
 *
 * Wraps UpsertSubscription: the subscription row gets `processed_at` = now,
 * `attempts` = 0 and no `last_error`.
 */
final class MarkGroupEventProcessed
{
    /**
     * @param Closure(string, int, string, ?string, int, ?string): void $upsertSubscription
     */
    public function __construct(
        private readonly Closure $upsertSubscription,
    ) {
    }

    public function __invoke(string $upsertSql, int $eventId, string $group): void
    {
        $now = (new DateTimeImmutable())->format('Y-m-d H:i:s.u');

        ($this->upsertSubscription)($upsertSql, $eventId, $group, $now, 0, null);
    }
}
