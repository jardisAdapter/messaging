<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use Throwable;

/**
 * Calls the message handler and turns its outcome into an error message.
 *
 * Returns null when the handler returned a truthy value; `Handler returned false` for a falsy
 * return; the message of anything the handler threw. A handler failure never escapes.
 */
final class InvokeHandler
{
    /**
     * @param array<string, mixed> $metadata
     */
    public function __invoke(callable $callback, mixed $payload, array $metadata): ?string
    {
        try {
            $result = $callback($payload, $metadata);
        } catch (Throwable $e) {
            return $e->getMessage();
        }

        return $result ? null : 'Handler returned false';
    }
}
