<?php

declare(strict_types=1);

namespace JardisAdapter\Messaging\Tests\Unit\Handler\Database;

use JardisAdapter\Messaging\Config\DatabaseTransportOptions;
use JardisAdapter\Messaging\Handler\Database\BuildNotifyChannel;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Unit test by design: BuildNotifyChannel is pure string logic without a database — the identifier limits of
 * `LISTEN` (≤ 63 bytes, unquoted lower-case characters) are checked here for any topic; that a real PostgreSQL
 * accepts the channel and delivers on it is covered by DatabasePostgresNotifyTest.
 */
class BuildNotifyChannelTest extends TestCase
{
    /**
     * @return array<string, array{0: string}>
     */
    public static function topics(): array
    {
        return [
            'identifier-like' => ['orders'],
            'empty' => [''],
            'quote, space, umlaut' => ['Order "Created" für Kunden'],
            '255 characters' => [str_pad('Ümlaut "x" ', 255, 'a')],
            'sql' => ['x; DROP TABLE domain_events; --'],
        ];
    }

    #[DataProvider('topics')]
    public function testChannelIsAValidUnquotedIdentifierWithoutTheRawTopic(string $topic): void
    {
        $channel = (new BuildNotifyChannel(new DatabaseTransportOptions()))($topic);

        $this->assertLessThanOrEqual(63, strlen($channel));
        $this->assertMatchesRegularExpression('/^[a-z_][a-z0-9_]*$/', $channel);
        if ($topic !== '') {
            $this->assertStringNotContainsString($topic, $channel);
        }
    }

    public function testChannelIsStableForTheSameTableAndTopic(): void
    {
        $options = new DatabaseTransportOptions(table: 'events');

        $this->assertSame(
            (new BuildNotifyChannel($options))('OrderCreated'),
            (new BuildNotifyChannel(new DatabaseTransportOptions(table: 'events')))('OrderCreated')
        );
    }

    public function testChannelDiffersPerTopicAndPerTable(): void
    {
        $build = new BuildNotifyChannel(new DatabaseTransportOptions(table: 'events'));
        $other = new BuildNotifyChannel(new DatabaseTransportOptions(table: 'other_events'));

        $this->assertNotSame($build('OrderCreated'), $build('OrderShipped'));
        $this->assertNotSame($build('OrderCreated'), $other('OrderCreated'));
    }
}
