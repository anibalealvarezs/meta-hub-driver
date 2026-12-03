<?php

declare(strict_types=1);

namespace Tests\Unit;

use Anibalealvarezs\FacebookGraphApi\FacebookGraphApi;
use Anibalealvarezs\MetaHubDriver\Drivers\FacebookMarketingDriver;
use Exception;
use PHPUnit\Framework\TestCase;

class FacebookMarketingDriverDailyFallbackTest extends TestCase
{
    private function makeTestableDriver(): FacebookMarketingDriver
    {
        return new class extends FacebookMarketingDriver {
            public function __construct()
            {
                $prop = new \ReflectionProperty(FacebookMarketingDriver::class, 'logger');
                $prop->setAccessible(true);
                $prop->setValue($this, null);
            }

            public function callFetchInsights(
                FacebookGraphApi $api,
                string $accountId,
                string $startDate,
                string $endDate,
                array $config = [],
                string $level = 'account'
            ): array {
                return $this->fetchInsights($api, $accountId, $startDate, $endDate, $config, $level);
            }
        };
    }

    public function testMultiDayUnknownErrorFallsBackToDailySlicesAndMergesRows(): void
    {
        $driver = $this->makeTestableDriver();
        $requestedRanges = [];

        $api = $this->createMock(FacebookGraphApi::class);
        $api->method('getAdAccountInsights')
            ->willReturnCallback(function (
                string $adAccountId,
                int $limit,
                array $metricBreakdown,
                $metricSet,
                array $additionalParams
            ) use (&$requestedRanges): array {
                $range = json_decode($additionalParams['time_range'], true);
                $since = $range['since'];
                $until = $range['until'];
                $requestedRanges[] = "{$since}..{$until}";

                if ($since !== $until) {
                    throw new Exception('Max retries reached. An unknown error occurred (Type: N/A, Code: 1)');
                }

                return ['data' => [['date_start' => $since, 'impressions' => '100']]];
            });

        $result = $driver->callFetchInsights($api, 'act_123', '2026-11-01', '2026-11-03');

        $this->assertCount(3, $result['data']);
        $this->assertSame(['2026-11-01', '2026-11-02', '2026-11-03'], array_column($result['data'], 'date_start'));
        $this->assertContains('2026-11-01..2026-11-01', $requestedRanges);
        $this->assertContains('2026-11-02..2026-11-02', $requestedRanges);
        $this->assertContains('2026-11-03..2026-11-03', $requestedRanges);
    }

    public function testSingleDayUnknownErrorDoesNotRecurseAndRethrows(): void
    {
        $driver = $this->makeTestableDriver();
        $api = $this->createMock(FacebookGraphApi::class);
        $api->method('getAdAccountInsights')
            ->willThrowException(new Exception('An unknown error occurred (Type: N/A, Code: 1)'));

        $this->expectException(Exception::class);
        $this->expectExceptionMessage('An unknown error occurred');

        $driver->callFetchInsights($api, 'act_123', '2026-11-01', '2026-11-01');
    }

    public function testFatalAuthErrorDoesNotSplitToDailySlices(): void
    {
        $driver = $this->makeTestableDriver();
        $calls = 0;

        $api = $this->createMock(FacebookGraphApi::class);
        $api->method('getAdAccountInsights')
            ->willReturnCallback(function () use (&$calls): array {
                $calls++;
                throw new Exception('Error validating access token (Type: OAuthException, Code: 190)');
            });

        try {
            $driver->callFetchInsights($api, 'act_123', '2026-11-01', '2026-11-05');
            $this->fail('Expected fatal auth exception to be thrown');
        } catch (Exception $e) {
            $this->assertStringContainsString('Error validating access token', $e->getMessage());
            $this->assertSame(1, $calls, 'Fatal error must fail immediately without retries or daily fallback');
        }
    }
}
