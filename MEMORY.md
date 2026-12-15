# Meta Hub Driver Memory

## Scope

- Package role: Normalization (Drivers)
- Purpose: This package operates within the Normalization (Drivers) layer of the APIs Hub SaaS hierarchy, providing data normalization for the Meta ecosystem.
- Dependency stance: Consumes `anibalealvarezs/api-client-skeleton`, `anibalealvarezs/api-driver-core`, and `anibalealvarezs/facebook-graph-api`; serves the Orchestrator (apis-hub).

## Local working rules

- Consult `AGENTS.md` first for package-specific instructions.
- Use this `MEMORY.md` for repository-specific decisions, learnings, and follow-up notes.
- Use `D:\laragon\www\_shared\AGENTS.md` and `D:\laragon\www\_shared\MEMORY.md` for cross-repository protocols and workspace-wide learnings.
- Keep secrets, credentials, tokens, and private endpoints out of this file.

## Current notes

- Meta Ads baseline-only mode (2026-10-30): explicit `breakdown_passes: none` (or empty list) runs only the unbroken pass. Missing legacy settings retain demographics; account overrides and enabled independent passes remain supported. The baseline MUST use `breakdowns=[]`, not null: both driver metric resolution and the SDK interpret null as legacy age/gender defaults. Tests exercise actual SDK query construction behind a fake HTTP boundary for all four entity levels, ensuring the `breakdowns` parameter is absent. See docs/surface-manifest.md and apis-hub/docs/facebook-marketing-analysis-and-implementation-plan.md. Facade’s new option requires the corrected driver in the tenant; no tag/Composer change is included.

- Meta driver should keep Facebook/Instagram normalization separate from UI or persistence logic.
- Use the canonical `instagram_account` account type for Instagram organic filtering and reporting.
- Keep Facebook Organic payloads aligned with the actual stored metric names, including the available `*_daily` content metrics and the IG account-level metric set.
- IG account context should resolve against the IG page identity when syncing mixed FB + IG data, so rows do not attach to the linked Facebook page entity incorrectly.
- Stock-style post aggregates now support `latest_snapshot` and `snapshot_delta`; UI selectors should match the backend aggregate mode and snapshot fallback behavior.
- FB Organic hierarchy should resolve the linked Facebook page from the channel `pages` configuration (`id` FB page platform id ↔ `ig_account` IG platform id) and query the FB subtable via `page_platform_id`, not by reusing the IG `page_id` entity id.
- FB Organic report now relies on backend support for relation-attribute filtering (`isAttribute`) so `page_platform_id` resolves by page platform id value instead of strict FK ID-only semantics.
- Shared Phase 2 pilot now also covers Meta Organic: `FacebookOrganicDriver` implements `AggregationProfileProviderInterface` and exposes aggregation capability profiles consumed by `apis-hub` planner capability checks.
- Read-only canonical metric equivalence pilot now includes Meta Marketing: `FacebookMarketingDriver` implements `CanonicalMetricDictionaryProviderInterface` and publishes canonical -> raw metric mappings (`conversions/results`, `roas_purchase/purchase_roas`, etc.) for aggregation-time SQL resolution without changing synced raw data.
- **Platform Identity**: Drivers now explicitly define their platform entity ID field (e.g., `facebook_page_id`, `instagram_business_account_id`) via `getPlatformEntityIdField()`, allowing the orchestrator to resolve them agnostically.
- **Redeclaration Fix**: Resolved a fatal error caused by duplicate `getCanonicalMetricDictionary` and `getAggregationProfiles` methods in `FacebookMarketingDriver` and `FacebookOrganicDriver` following the transition to the new interfaces.
- **Redeclaration Fix (updateConfiguration)**: Resolved a fatal error in both `FacebookMarketingDriver.php` and `FacebookOrganicDriver.php` caused by duplicate `updateConfiguration` methods that were erroneously appended during deployment.
- **FB Organic Page Metrics Correction**: Isolated `page_views_total` and `page_video_views` (as `video_views`) into separate canonical metrics in both `meta-hub-driver` and `api-driver-core`. Aligned `fb-organic-reports.js` subtable columns to render the correct 6 metrics (`reach`, `page_views_total`, `video_views`, `follows_and_unfollows`, `total_interactions`, and `likes`), and explicitly added `channel: 'facebook_organic'` and `period: 'daily'` filters to ensure stable aggregation resolution.
- **Meta Ad Account ID Prefix Normalization**: Updated `FacebookMarketingDriver::updateConfiguration` to normalize ad account IDs (stripping the `act_` prefix) when performing existence/change checks against fresh and selected accounts, while prepending `act_` for new ad accounts written to the YAML configuration to align with integration tests and preserve legacy compatibility.
- **Facebook Leads Driver**: Integrated `FacebookLeadsDriver` under the `facebook_leads` channel, synchronizing lead entities dynamically using page form leads, storing the results in `ChanneledCustomer` entities, and using synthetic emails (`{leadId}@leads.facebook.com`) when raw emails are not captured by forms to align with the nullable email constraint.
- **Meta Leads Compliance & Architecture Strategy (2026-11-29)**: Documented the full `leads_retrieval` App Review, PII retention, and cross-channel attribution strategy in `docs/meta-leads-compliance-and-architecture-strategy.md` (90-day `created_time`-anchored PII scrub, Meta-only vs. multi-channel parent `Customer` anonymization rules, explicit deletion unlinking, dual entity+metrics sync, and Public API/MCP PII redaction).
- **Track 2 Phase 2.2a — Funnel Capability Adoption**: Implemented `FunnelCapabilityProviderInterface` across `FacebookMarketingDriver` (`paid_media`, `supportsObjectiveSplitting: true`, `mapCampaignObjectiveToCanonical()`, plus `landing_page_views` and `video_views` canonical mappings), `FacebookOrganicDriver` (`organic_social`, `tofu`/`mofu`/`retention`), and `FacebookLeadsDriver` (`lead_capture`, `mofu`/`bofu` with `leads_submitted` primary signal), with unit tests in `tests/Unit/MetaFunnelCapabilitiesTest.php`.
