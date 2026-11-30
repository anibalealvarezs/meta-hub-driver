<?php

namespace Anibalealvarezs\MetaHubDriver\Tests\Unit;

use Anibalealvarezs\ApiDriverCore\Interfaces\AuthProviderInterface;
use Anibalealvarezs\FacebookGraphApi\FacebookGraphApi;
use Anibalealvarezs\MetaHubDriver\Drivers\FacebookLeadsDriver;
use DateTime;
use PHPUnit\Framework\TestCase;

class FacebookLeadsDriverTest extends TestCase
{
    public function testSyncExtractsAttributionSets90DayExpiryAndEmitsDailyMetrics(): void
    {
        $authProvider = $this->createMock(AuthProviderInterface::class);
        $authProvider->method('getUserId')->willReturn('user_1');
        $authProvider->method('getAccessToken')->willReturn('token_1');
        $authProvider->method('getTokenRefresherCallback')->willReturn(null);

        $mockApi = $this->createMock(FacebookGraphApi::class);
        $mockApi->method('getPageLeadgenForms')->willReturn([
            'data' => [
                ['id' => 'form_1', 'name' => 'Promo Form'],
            ],
        ]);
        $mockApi->method('getFormLeads')->willReturn([
            'data' => [
                [
                    'id'           => 'lead_paid_1',
                    'created_time' => '2026-10-01T12:00:00+0000',
                    'ad_id'        => 'ad_10',
                    'adset_id'     => 'adset_20',
                    'campaign_id'  => 'camp_30',
                    'form_id'      => 'form_1',
                    'platform'     => 'fb',
                    'field_data'   => [
                        ['name' => 'email', 'values' => ['lead@example.com']],
                    ],
                ],
                [
                    'id'           => 'lead_org_2',
                    'created_time' => '2026-10-01T15:00:00+0000',
                    'form_id'      => 'form_1',
                    'platform'     => 'ig',
                    'field_data'   => [],
                ],
            ],
        ]);

        $driver = new class($authProvider, null, $mockApi) extends FacebookLeadsDriver {
            private FacebookGraphApi $mockApi;
            public function __construct($authProvider, $logger, FacebookGraphApi $mockApi)
            {
                parent::__construct($authProvider, $logger);
                $this->mockApi = $mockApi;
            }
            protected function initializeApi(array $config): FacebookGraphApi
            {
                return $this->mockApi;
            }
        };

        $captured = [];
        $driver->setDataProcessor(function ($collection, string $entityType) use (&$captured) {
            $captured[] = ['type' => $entityType, 'items' => $collection];
        });

        $response = $driver->sync(
            new DateTime('2026-10-01'),
            new DateTime('2026-10-02'),
            ['pages' => [['id' => 'page_99', 'enabled' => true]]]
        );

        $this->assertSame(200, $response->getStatusCode());
        $this->assertCount(2, $captured);

        // First call: channeled_customer entities
        $this->assertSame('channeled_customer', $captured[0]['type']);
        $items = $captured[0]['items']->all();
        $this->assertCount(2, $items);
        $this->assertSame('lead@example.com', $items[0]->get('email'));
        $this->assertSame('2026-12-30 12:00:00', $items[0]->get('pii_expires_at'));
        $this->assertSame('camp_30', $items[0]->get('lead_data')[0]['campaign_id']);
        $this->assertSame('lead_org_2@leads.facebook.com', $items[1]->get('email'));

        // Second call: zero-PII daily metrics
        $this->assertSame('metric', $captured[1]['type']);
        $metricItems = $captured[1]['items']->all();
        $metricMap = [];
        foreach ($metricItems as $m) {
            $key = $m->get('name') . '|' . ($m->getData()['ad_id'] ?? 'organic');
            $metricMap[$key] = $m->get('value');
        }
        $this->assertSame(1, $metricMap['leads_submitted|ad_10']);
        $this->assertSame(1, $metricMap['leads_paid|ad_10']);
        $this->assertSame(1, $metricMap['leads_with_email|ad_10']);
        $this->assertSame(1, $metricMap['leads_submitted|organic']);
        $this->assertSame(1, $metricMap['leads_organic|organic']);
    }
}
