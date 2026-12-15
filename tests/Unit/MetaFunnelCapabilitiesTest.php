<?php

declare(strict_types=1);

namespace Tests\Unit;

use Anibalealvarezs\ApiDriverCore\Enums\CanonicalCampaignObjective;
use Anibalealvarezs\ApiDriverCore\Enums\FunnelRole;
use Anibalealvarezs\ApiDriverCore\Enums\FunnelStage;
use Anibalealvarezs\ApiDriverCore\Interfaces\FunnelCapabilityProviderInterface;
use Anibalealvarezs\MetaHubDriver\Drivers\FacebookLeadsDriver;
use Anibalealvarezs\MetaHubDriver\Drivers\FacebookMarketingDriver;
use Anibalealvarezs\MetaHubDriver\Drivers\FacebookOrganicDriver;
use PHPUnit\Framework\TestCase;

final class MetaFunnelCapabilitiesTest extends TestCase
{
    public function testFacebookMarketingFunnelCapabilities(): void
    {
        $this->assertTrue(is_subclass_of(FacebookMarketingDriver::class, FunnelCapabilityProviderInterface::class));
        $this->assertSame([FunnelRole::PAID_MEDIA], FacebookMarketingDriver::getFunnelRoles());
        $this->assertTrue(FacebookMarketingDriver::supportsObjectiveSplitting());

        $signals = FacebookMarketingDriver::getFunnelStageSignals();
        $this->assertArrayHasKey(FunnelStage::TOFU->value, $signals);
        $this->assertArrayHasKey(FunnelStage::MOFU->value, $signals);
        $this->assertArrayHasKey(FunnelStage::BOFU->value, $signals);
        $this->assertContains('landing_page_views', $signals[FunnelStage::MOFU->value]['metrics']);
        $this->assertContains('video_views', $signals[FunnelStage::TOFU->value]['metrics']);

        $this->assertSame(CanonicalCampaignObjective::AWARENESS, FacebookMarketingDriver::mapCampaignObjectiveToCanonical('OUTCOME_AWARENESS'));
        $this->assertSame(CanonicalCampaignObjective::TRAFFIC, FacebookMarketingDriver::mapCampaignObjectiveToCanonical('LINK_CLICKS'));
        $this->assertSame(CanonicalCampaignObjective::LEADS, FacebookMarketingDriver::mapCampaignObjectiveToCanonical('OUTCOME_LEADS'));
        $this->assertSame(CanonicalCampaignObjective::SALES, FacebookMarketingDriver::mapCampaignObjectiveToCanonical('CONVERSIONS'));
        $this->assertSame(CanonicalCampaignObjective::OTHER, FacebookMarketingDriver::mapCampaignObjectiveToCanonical('UNKNOWN'));

        $bridge = FacebookMarketingDriver::getIdentityBridgeCapabilities();
        $this->assertTrue($bridge['participates_in_journeys']);
        $this->assertSame('touchpoint', $bridge['role']);
    }

    public function testFacebookOrganicFunnelCapabilities(): void
    {
        $this->assertTrue(is_subclass_of(FacebookOrganicDriver::class, FunnelCapabilityProviderInterface::class));
        $this->assertSame([FunnelRole::ORGANIC_SOCIAL], FacebookOrganicDriver::getFunnelRoles());
        $this->assertFalse(FacebookOrganicDriver::supportsObjectiveSplitting());

        $signals = FacebookOrganicDriver::getFunnelStageSignals();
        $this->assertArrayHasKey(FunnelStage::TOFU->value, $signals);
        $this->assertArrayHasKey(FunnelStage::RETENTION->value, $signals);
    }

    public function testFacebookLeadsFunnelCapabilities(): void
    {
        $this->assertTrue(is_subclass_of(FacebookLeadsDriver::class, FunnelCapabilityProviderInterface::class));
        $this->assertSame([FunnelRole::LEAD_CAPTURE], FacebookLeadsDriver::getFunnelRoles());
        $this->assertFalse(FacebookLeadsDriver::supportsObjectiveSplitting());

        $signals = FacebookLeadsDriver::getFunnelStageSignals();
        $this->assertArrayHasKey(FunnelStage::MOFU->value, $signals);
        $this->assertArrayHasKey(FunnelStage::BOFU->value, $signals);
        $this->assertSame('leads_submitted', $signals[FunnelStage::BOFU->value]['primary_metric']);

        $bridge = FacebookLeadsDriver::getIdentityBridgeCapabilities();
        $this->assertTrue($bridge['participates_in_journeys']);
        $this->assertSame('conversion', $bridge['role']);
    }
}
