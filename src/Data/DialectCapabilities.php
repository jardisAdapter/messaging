<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Data;

/**
 * Dialect-specific building blocks of the database transport.
 *
 * Built once per consumer by SelectDialectStrategy; consumers only read it.
 */
final readonly class DialectCapabilities
{
    /**
     * @param string $subscriptionUpsertSql Fan-out: insert or overwrite the subscription row
     *                                      (binds :event_id, :group, :processed_at, :attempts, :error)
     * @param string $attemptUpsertSql      Fan-out: insert with attempts = 1 or increment attempts atomically
     *                                      (binds :event_id, :group, :error)
     */
    public function __construct(
        public string $subscriptionUpsertSql,
        public string $attemptUpsertSql,
    ) {
    }
}
