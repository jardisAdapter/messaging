<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Data;

use Closure;

/**
 * Dialect-specific building blocks of the database transport.
 *
 * Built once per consumer and once per publisher by SelectDialectStrategy; both only read it.
 */
final readonly class DialectCapabilities
{
    /**
     * @param string $subscriptionUpsertSql Fan-out: insert or overwrite the subscription row
     *                                      (binds :event_id, :group, :processed_at, :attempts, :error)
     * @param string $attemptUpsertSql      Fan-out: insert with attempts = 1 or increment attempts atomically
     *                                      (binds :event_id, :group, :error)
     * @param Closure(int, ?string, Closure(): void): bool $claim
     *        Wraps the processing of one event (event id, group or null, processing step);
     *        returns false when the event was skipped (the processing step did not run)
     * @param Closure(Closure(): ?string): ?string $isolate
     *        Wraps the handler call only; the wrapped call and the result return the handler's
     *        error message, null on success
     * @param Closure(string, Closure(Closure(): void): void): void $wait
     *        Runs the consume loop of a topic (topic, loop); the loop calls the given wait step between two
     *        rounds — PostgreSQL: until a notification of the topic, at most `pollingIntervalMs`; otherwise
     *        `pollingIntervalMs`
     * @param Closure(string, string): bool $notify
     *        Stores one event (topic, payload) — PostgreSQL: and notifies the waiting consumers of the topic
     *        in the same statement
     */
    public function __construct(
        public string $subscriptionUpsertSql,
        public string $attemptUpsertSql,
        public Closure $claim,
        public Closure $isolate,
        public Closure $wait,
        public Closure $notify,
    ) {
    }
}
