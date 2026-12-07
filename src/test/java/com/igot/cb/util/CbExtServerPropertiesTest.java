package com.igot.cb.util;

import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class CbExtServerPropertiesTest {

    @Test
    void testGetCbPlanUpdatePublishAuthorizedRoles() {
        CbExtServerProperties properties = new CbExtServerProperties();
        ReflectionTestUtils.setField(properties, "cbPlanUpdatePublishAuthorizedRoles", "ADMIN,MANAGER,EDITOR");
        
        List<String> roles = properties.getCbPlanUpdatePublishAuthorizedRoles();
        
        assertEquals(3, roles.size());
        assertTrue(roles.contains("ADMIN"));
        assertTrue(roles.contains("MANAGER"));
        assertTrue(roles.contains("EDITOR"));
    }

    @Test
    void testGetCbPlanUpdatePublishAuthorizedRolesWithSingleRole() {
        CbExtServerProperties properties = new CbExtServerProperties();
        ReflectionTestUtils.setField(properties, "cbPlanUpdatePublishAuthorizedRoles", "ADMIN");
        
        List<String> roles = properties.getCbPlanUpdatePublishAuthorizedRoles();
        
        assertEquals(1, roles.size());
        assertEquals("ADMIN", roles.get(0));
    }

    @Test
    void testGetCbPlanUpdatePublishAuthorizedRolesWithEmptyString() {
        CbExtServerProperties properties = new CbExtServerProperties();
        ReflectionTestUtils.setField(properties, "cbPlanUpdatePublishAuthorizedRoles", "");
        
        List<String> roles = properties.getCbPlanUpdatePublishAuthorizedRoles();
        
        assertEquals(1, roles.size());
        assertEquals("", roles.get(0));
    }

    @Test
    void testSetCbPlanUpdatePublishAuthorizedRoles() {
        CbExtServerProperties properties = new CbExtServerProperties();
        
        properties.setCbPlanUpdatePublishAuthorizedRoles("USER,GUEST");
        
        List<String> roles = properties.getCbPlanUpdatePublishAuthorizedRoles();
        assertEquals(2, roles.size());
        assertTrue(roles.contains("USER"));
        assertTrue(roles.contains("GUEST"));
    }

    @Test
    void testGetCbPlanUpdateAllowedFields() {
        CbExtServerProperties properties = new CbExtServerProperties();
        ReflectionTestUtils.setField(properties, "cbPlanUpdateAllowedFields", "field1,field2,field3");
        List<String> fields = properties.getCbPlanUpdateAllowedFields();
        assertEquals(3, fields.size());
        assertTrue(fields.contains("field1"));
        assertTrue(fields.contains("field2"));
        assertTrue(fields.contains("field3"));
    }
    @Test
    void testPrivateVariablesViaGettersAndSetters() {
    CbExtServerProperties properties = new CbExtServerProperties();

    // Set values using setters
    properties.setCpPlanIndex("testIndex");
    properties.setElasticCbPlanJsonPath("testPath");
    properties.setMsgOnUserGroupRestrictionForAllOrg("testMsg");
    properties.setNonTextFields("fieldA,fieldB");
    properties.setNotificationSupportMail("support@test.com");
    properties.setSbUrl("http://test-sb-url");
    properties.setUserSearchEndPoint("http://test-user-search");
    properties.setNotificationServiceHost("http://test-host");
    properties.setNotificationAsyncPath("/async");
    properties.setCbWrapperNotificationHost("http://wrapper-host");
    properties.setCbWrapperNotificationPath("/wrapper-path");

    // Assert values using getters
    assertEquals("testIndex", properties.getCpPlanIndex());
    assertEquals("testPath", properties.getElasticCbPlanJsonPath());
    assertEquals("testMsg", properties.getMsgOnUserGroupRestrictionForAllOrg());
    assertEquals("fieldA,fieldB", properties.getNonTextFields());
    assertEquals("support@test.com", properties.getNotificationSupportMail());
    assertEquals("http://test-sb-url", properties.getSbUrl());
    assertEquals("http://test-user-search", properties.getUserSearchEndPoint());
    assertEquals("http://test-host", properties.getNotificationServiceHost());
    assertEquals("/async", properties.getNotificationAsyncPath());
    assertEquals("http://wrapper-host", properties.getCbWrapperNotificationHost());
    assertEquals("/wrapper-path", properties.getCbWrapperNotificationPath());
}

    @Test
    void testRemainingLombokGeneratedGettersAndSetters() {
        CbExtServerProperties properties = new CbExtServerProperties();

        properties.setOrgEligibilityIndex("orgEligIndex");
        properties.setElasticOrgEligibilityJsonPath("orgEligJsonPath");
        properties.setPromotionalContentCacheMaxSize(5000);
        properties.setPromotionalContentCacheWarmingEnabled(true);
        properties.setPromotionalContentCacheBatchSize(500);
        properties.setPromotionalContentCacheMaxQuerySize(10000);
        properties.setExternalTrainingBulkUploadTable("bulkUploadTable");
        properties.setExternalTrainingBulkUploadTopic("bulkUploadTopic");
        properties.setExternalTrainingBulkUploadTopicGroup("bulkUploadTopicGroup");
        properties.setExternalTrainingBulkUploadContainerName("bulkUploadContainer");
        properties.setBulkUploadCsvDelimiter(',');
        properties.setExternalTrainingEnrolmentsTableName("enrolmentsTable");
        properties.setCloudContainerName("cloudContainer");
        properties.setCloudStorageTypeName("cloudStorageType");
        properties.setCloudStorageKey("cloudStorageKey");
        properties.setCloudStorageSecret("cloudStorageSecret");
        properties.setCloudStorageEndpoint("cloudStorageEndpoint");
        properties.setUserCompetencyMappingEventTopic("competencyMappingTopic");
        properties.setUserIssueCertificateForEventTopic("issueCertificateTopic");
        properties.setExternalTrainingEnrolmentBatchLookupTableName("enrolmentBatchLookupTable");
        properties.setExternalTrainingUserBulkUploadSampleFileName("sampleFile.csv");
        properties.setExternalTrainingDefaultPosterImage("posterImage.png");
        properties.setDomainHost("http://domain-host");
        properties.setExternalTrainingBatchSize(250);

        assertEquals("orgEligIndex", properties.getOrgEligibilityIndex());
        assertEquals("orgEligJsonPath", properties.getElasticOrgEligibilityJsonPath());
        assertEquals(5000, properties.getPromotionalContentCacheMaxSize());
        assertTrue(properties.isPromotionalContentCacheWarmingEnabled());
        assertEquals(500, properties.getPromotionalContentCacheBatchSize());
        assertEquals(10000, properties.getPromotionalContentCacheMaxQuerySize());
        assertEquals("bulkUploadTable", properties.getExternalTrainingBulkUploadTable());
        assertEquals("bulkUploadTopic", properties.getExternalTrainingBulkUploadTopic());
        assertEquals("bulkUploadTopicGroup", properties.getExternalTrainingBulkUploadTopicGroup());
        assertEquals("bulkUploadContainer", properties.getExternalTrainingBulkUploadContainerName());
        assertEquals(',', properties.getBulkUploadCsvDelimiter());
        assertEquals("enrolmentsTable", properties.getExternalTrainingEnrolmentsTableName());
        assertEquals("cloudContainer", properties.getCloudContainerName());
        assertEquals("cloudStorageType", properties.getCloudStorageTypeName());
        assertEquals("cloudStorageKey", properties.getCloudStorageKey());
        assertEquals("cloudStorageSecret", properties.getCloudStorageSecret());
        assertEquals("cloudStorageEndpoint", properties.getCloudStorageEndpoint());
        assertEquals("competencyMappingTopic", properties.getUserCompetencyMappingEventTopic());
        assertEquals("issueCertificateTopic", properties.getUserIssueCertificateForEventTopic());
        assertEquals("enrolmentBatchLookupTable", properties.getExternalTrainingEnrolmentBatchLookupTableName());
        assertEquals("sampleFile.csv", properties.getExternalTrainingUserBulkUploadSampleFileName());
        assertEquals("posterImage.png", properties.getExternalTrainingDefaultPosterImage());
        assertEquals("http://domain-host", properties.getDomainHost());
        assertEquals(250, properties.getExternalTrainingBatchSize());
    }

    @Test
    void testRedisEndpointGettersAndSetters() {
        CbExtServerProperties properties = new CbExtServerProperties();

        properties.setCbPlanRedisHost("cbplan-redis");
        properties.setCbPlanRedisPort(6380);
        properties.setCbPlanRedisDbIndex(1);
        properties.setUserProfileRedisHost("userprofile-redis");
        properties.setUserProfileRedisPort(6381);
        properties.setUserProfileRedisDbIndex(2);
        properties.setExtContentRedisHost("extcontent-redis");
        properties.setExtContentRedisPort(6382);
        properties.setExtContentRedisDbIndex(3);

        assertEquals("cbplan-redis", properties.getCbPlanRedisHost());
        assertEquals(6380, properties.getCbPlanRedisPort());
        assertEquals(1, properties.getCbPlanRedisDbIndex());
        assertEquals("userprofile-redis", properties.getUserProfileRedisHost());
        assertEquals(6381, properties.getUserProfileRedisPort());
        assertEquals(2, properties.getUserProfileRedisDbIndex());
        assertEquals("extcontent-redis", properties.getExtContentRedisHost());
        assertEquals(6382, properties.getExtContentRedisPort());
        assertEquals(3, properties.getExtContentRedisDbIndex());
    }

    @Test
    void testProviderAccessSettingsProperties() {
        CbExtServerProperties properties = new CbExtServerProperties();

        properties.setCbPoresServiceHost("http://pores");
        properties.setContentPartnerReadEndPoint("/contentpartner/v1/read/");
        properties.setProviderAccessSettingsMaxUserGroups(5);
        properties.setProviderAccessSettingsMaxCriteriaValues(500);
        properties.setProviderAccessSettingsLimitedCriteriaKeys("user,rootorgid");
        properties.setProviderAccessSettingsAllowedCriteriaKeys("user,rootorgid,group");
        properties.setProviderLicenceAlertThresholds("50,100");
        properties.setProviderLicenceAlertMaxRecipients(100);
        properties.setProviderLicenceAlertMaxThresholds(5);
        properties.setProviderLicenceAlertEmailRegex("^.+@.+$");

        assertEquals("http://pores", properties.getCbPoresServiceHost());
        assertEquals("/contentpartner/v1/read/", properties.getContentPartnerReadEndPoint());
        assertEquals(5, properties.getProviderAccessSettingsMaxUserGroups());
        assertEquals(500, properties.getProviderAccessSettingsMaxCriteriaValues());
        assertEquals(List.of("user", "rootorgid"), properties.getProviderAccessSettingsLimitedCriteriaKeysList());
        assertEquals(List.of("user", "rootorgid", "group"), properties.getProviderAccessSettingsAllowedCriteriaKeysList());
        assertEquals(List.of("50", "100"), properties.getProviderLicenceAlertThresholdsList());
        assertEquals(100, properties.getProviderLicenceAlertMaxRecipients());
        assertEquals(5, properties.getProviderLicenceAlertMaxThresholds());
        assertEquals("^.+@.+$", properties.getProviderLicenceAlertEmailRegex());
        assertEquals("user,rootorgid", properties.getProviderAccessSettingsLimitedCriteriaKeys());
        assertEquals("user,rootorgid,group", properties.getProviderAccessSettingsAllowedCriteriaKeys());
        assertEquals("50,100", properties.getProviderLicenceAlertThresholds());
    }

    @Test
    void testRemainingV3AndCassandraGettersAndSetters() {
        CbExtServerProperties properties = new CbExtServerProperties();

        properties.setLocalBasePath("/tmp/base");
        properties.setCbPlanEnrichedContentFields("field1,field2,field3");
        properties.setCbPlanV3BatchSize(50);
        properties.setCbPlanV3CacheTtlMinutes(60);
        properties.setCbPlanV3CaffineCacheMaxSize(1000);
        properties.setCbPlanV3RedisCacheTtlSeconds(3600);
        properties.setCassandraQueryLimitPrimaryKey(10);
        properties.setCassandraQueryLimitUserExtendedProfile(20);
        properties.setUserGroupUpdateAuthorizedRole("ADMIN");
        properties.setCbPlanV4UserGroupBatchSize(25);
        properties.setUserGroupIndex("usergroup-index");
        properties.setElasticUserGroupJsonPath("usergroup.json");
        properties.setSbSearchServiceHost("http://search-host");
        properties.setSbCompositeV4Search("/v4/search");
        properties.setModeratedCourseSearchRequest("{}");
        properties.setEnrolmentDictionaryUrl("http://enrolment-url");
        properties.setLmsServiceHost("http://lms-host");
        properties.setStandaloneAssessmentSearchRequest("{}");
        properties.setEnrollmentDetailsUrl("http://enrollment-details");

        assertEquals("/tmp/base", properties.getLocalBasePath());
        assertEquals("field1,field2,field3", properties.getCbPlanEnrichedContentFields());
        assertEquals(List.of("field1", "field2", "field3"), properties.getCbPlanEnrichedContentFieldsList());
        assertEquals(50, properties.getCbPlanV3BatchSize());
        assertEquals(60, properties.getCbPlanV3CacheTtlMinutes());
        assertEquals(1000, properties.getCbPlanV3CaffineCacheMaxSize());
        assertEquals(3600, properties.getCbPlanV3RedisCacheTtlSeconds());
        assertEquals(10, properties.getCassandraQueryLimitPrimaryKey());
        assertEquals(20, properties.getCassandraQueryLimitUserExtendedProfile());
        assertEquals("ADMIN", properties.getUserGroupUpdateAuthorizedRole());
        assertEquals(25, properties.getCbPlanV4UserGroupBatchSize());
        assertEquals("usergroup-index", properties.getUserGroupIndex());
        assertEquals("usergroup.json", properties.getElasticUserGroupJsonPath());
        assertEquals("http://search-host", properties.getSbSearchServiceHost());
        assertEquals("/v4/search", properties.getSbCompositeV4Search());
        assertEquals("{}", properties.getModeratedCourseSearchRequest());
        assertEquals("http://enrolment-url", properties.getEnrolmentDictionaryUrl());
        assertEquals("http://lms-host", properties.getLmsServiceHost());
        assertEquals("{}", properties.getStandaloneAssessmentSearchRequest());
        assertEquals("http://enrollment-details", properties.getEnrollmentDetailsUrl());
    }

    @Test
    void testRemainingV4AndUserGroupGettersAndSetters() {
        CbExtServerProperties properties = new CbExtServerProperties();

        properties.setUserGroupEditUnauthorizedMsg("unauthorized");
        properties.setUserGroupEditMissingRoleMsg("missing role");
        properties.setCbPlanV4Keyspace("keyspace");
        properties.setCbPlanV4PlanTable("plan_table");
        properties.setCbPlanV4UserGroupTable("usergroup_table");
        properties.setCbPlanV4LookupByOrgTable("lookup_org_table");
        properties.setCbPlanV4LookupByAllOrgTable("lookup_all_org_table");
        properties.setCbPlanV4LookupByMinistryOrStateIdTable("lookup_ministry_table");
        properties.setCbPlanV4ContentLookupTable("content_lookup_table");
        properties.setUserGroupAllowMultipleRootOrgIds(true);
        properties.setUserGroupAllowEmptyRootOrgIds(true);
        properties.setCbPlanContentSyncAsync(false);
        properties.setCbPlanV4DictionaryRedisCacheTtlSeconds(1800);
        properties.setCbPlanV4CaLinkedRetireWarning("warning message");
        properties.setCbPlanV4CacheInvalidateAsync(true);

        assertEquals("unauthorized", properties.getUserGroupEditUnauthorizedMsg());
        assertEquals("missing role", properties.getUserGroupEditMissingRoleMsg());
        assertEquals("keyspace", properties.getCbPlanV4Keyspace());
        assertEquals("plan_table", properties.getCbPlanV4PlanTable());
        assertEquals("usergroup_table", properties.getCbPlanV4UserGroupTable());
        assertEquals("lookup_org_table", properties.getCbPlanV4LookupByOrgTable());
        assertEquals("lookup_all_org_table", properties.getCbPlanV4LookupByAllOrgTable());
        assertEquals("lookup_ministry_table", properties.getCbPlanV4LookupByMinistryOrStateIdTable());
        assertEquals("content_lookup_table", properties.getCbPlanV4ContentLookupTable());
        assertTrue(properties.isUserGroupAllowMultipleRootOrgIds());
        assertTrue(properties.isUserGroupAllowEmptyRootOrgIds());
        assertFalse(properties.isCbPlanContentSyncAsync());
        assertEquals(1800, properties.getCbPlanV4DictionaryRedisCacheTtlSeconds());
        assertEquals("warning message", properties.getCbPlanV4CaLinkedRetireWarning());
        assertTrue(properties.isCbPlanV4CacheInvalidateAsync());
    }
}
