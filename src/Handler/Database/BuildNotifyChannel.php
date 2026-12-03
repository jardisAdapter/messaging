<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;

/**
 * Builds the PostgreSQL notification channel of one topic: `jm_` + md5 over the events table and the topic.
 *
 * `LISTEN` takes an identifier — at most 63 bytes, not bindable — while a topic may hold 255 characters of any
 * kind (`VARCHAR(255)`). The channel therefore never contains the raw topic: 35 characters of `[a-z0-9_]`, the
 * same for publisher and consumer of the same table and topic, distinct per table so that two event tables in
 * one database do not wake each other.
 */
final class BuildNotifyChannel
{
    public function __construct(
        private readonly DatabaseTransportOptions $options,
    ) {
    }

    public function __invoke(string $topic): string
    {
        return 'jm_' . md5($this->options->table . '|' . $topic);
    }
}
