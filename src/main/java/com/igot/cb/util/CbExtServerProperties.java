package com.igot.cb.util;

import lombok.Getter;
import lombok.Setter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;

@Component
@Getter
@Setter
public class CbExtServerProperties {

    @Value("${cb-plan.update.publish.authorized.roles}")
    private String cbPlanUpdatePublishAuthorizedRoles;

    @Value("${local.base.path:/tmp/}")
    private String localBasePath;

    @Value("${cb.plan.v2.index}")
    private String cpPlanIndex;

    @Value("${cbplan.allowed.fields.update}")
    private String cbPlanUpdateAllowedFields;

    @Value("${elastic.required.field.cb.plan.json.path}")
    private String elasticCbPlanJsonPath;

    @Value("${org.eligibility.index}")
    private String orgEligibilityIndex;

    @Value("${elastic.required.field.org.eligibility.json.path}")
    private String elasticOrgEligibilityJsonPath;

    @Value("${msg.on.user.group.restriction.for.all.org}")
    private String msgOnUserGroupRestrictionForAllOrg;

    @Value("${non.text.fields}")
    private String nonTextFields;

    public List<String> getCbPlanUpdatePublishAuthorizedRoles() {
        return Arrays.asList(cbPlanUpdatePublishAuthorizedRoles.split(",", -1));
    }

    public void setCbPlanUpdatePublishAuthorizedRoles(String cbPlanUpdatePublishAuthorizedRoles) {
        this.cbPlanUpdatePublishAuthorizedRoles = cbPlanUpdatePublishAuthorizedRoles;
    }

    public List<String> getCbPlanUpdateAllowedFields() {
        return Arrays.asList(cbPlanUpdateAllowedFields.split(",", -1));
    }

    @Value("${notification.support.mail}")
    private String notificationSupportMail;

    @Value("${sb.service.url}")
    private String sbUrl;

    @Value("${sunbird.user.search.endpoint}")
    private String userSearchEndPoint;

    @Value("${notification.service.host}")
    private String notificationServiceHost;

    @Value("${notification.async.path}")
    private String notificationAsyncPath;

    @Value("${cb.wrapper.notification.host}")
    private String cbWrapperNotificationHost;

    @Value("${cb.wrapper.notification.path}")
    private String cbWrapperNotificationPath;

    @Value("${promotional.content.cache.max.size}")
    private int promotionalContentCacheMaxSize;

    @Value("${promotional.content.cache.warming.enabled}")
    private boolean promotionalContentCacheWarmingEnabled;

    @Value("${promotional.content.cache.batch.size}")
    private int promotionalContentCacheBatchSize;

    @Value("${promotional.content.cache.max.query.size}")
    private int promotionalContentCacheMaxQuerySize;

    @Value("${external.training.bulk.upload.table}")
    private String externalTrainingBulkUploadTable;

    @Value("${external.training.user.bulk.upload.topic}")
    private String externalTrainingBulkUploadTopic;

    @Value("${external.training.user.bulk.upload.topic.group}")
    private String externalTrainingBulkUploadTopicGroup;

    @Value("${external.training.user.bulk.upload.container.name}")
    private String externalTrainingBulkUploadContainerName;

    @Value("${bulk.upload.csv.delimiter}")
    private char bulkUploadCsvDelimiter;

    @Value("${external.training.enrolment.table.name}")
    private String externalTrainingEnrolmentsTableName;

    @Value("${cloud.container.name}")
    private String cloudContainerName;

    @Value("${cloud.storage.type.name}")
    private String cloudStorageTypeName;

    @Value("${cloud.storage.key}")
    private String cloudStorageKey;

    @Value("${cloud.storage.secret}")
    private String cloudStorageSecret;

    @Value("${cloud.storage.endpoint}")
    private String cloudStorageEndpoint;

    @Value("${user.competency.mapping.event.topic}")
    private String userCompetencyMappingEventTopic;

    @Value("${user.issue.certificate.for.event.topic}")
    private String userIssueCertificateForEventTopic;

    @Value("${external.training.enrolment.batchlookup.table.name}")
    private String externalTrainingEnrolmentBatchLookupTableName;

    @Value("${external.training.user.bulk.upload.sample.file.name}")
    private String externalTrainingUserBulkUploadSampleFileName;

    @Value("${external.training.default.poster.image}")
    private String externalTrainingDefaultPosterImage;

    @Value("${domain.host}")
    private String domainHost;

    @Value("${external.training.batch.size}")
    private int externalTrainingBatchSize;

    @Value("${cbplan.enriched.content.fields}")
    private String cbPlanEnrichedContentFields;

    @Value("${cb.plan.v3.batch.size}")
    private int cbPlanV3BatchSize;

    @Value("${cb.plan.v3.cache.ttl.minutes}")
    private int cbPlanV3CacheTtlMinutes;

    @Value("${cb.plan.v3.caffine.cache.max.size}")
    private int cbPlanV3CaffineCacheMaxSize;

    @Value("${cb.plan.v3.redis.cache.ttl.seconds}")
    private int cbPlanV3RedisCacheTtlSeconds;

    @Value("${cassandra.query.limit.primary.key}")
    private int cassandraQueryLimitPrimaryKey;

    @Value("${cassandra.query.limit.user.extended.profile}")
    private int cassandraQueryLimitUserExtendedProfile;

    @Value("${usergroup.update.authorized.role}")
    private String userGroupUpdateAuthorizedRole;

    @Value("${cb.plan.v4.usergroup.batch.size}")
    private int cbPlanV4UserGroupBatchSize;

    @Value("${user.group.index}")
    private String userGroupIndex;

    @Value("${elastic.required.field.user.group.json.path}")
    private String elasticUserGroupJsonPath;

    @Value("${sb.search.service.host}")
    private String sbSearchServiceHost;

    @Value("${sb.composite.v4.search}")
    private String sbCompositeV4Search;

    @Value("${moderated.course.search.request}")
    private String moderatedCourseSearchRequest;

    @Value("${enrolment.dictionary.url}")
    private String enrolmentDictionaryUrl;

    @Value("${lms.host}")
    private String lmsServiceHost;

    @Value("${standalone.assessment.search.request}")
    private String standaloneAssessmentSearchRequest;

    @Value("${lms.enrollment.details.url}")
    private String enrollmentDetailsUrl;

    @Value("${usergroup.edit.unauthorized.msg}")
    private String userGroupEditUnauthorizedMsg;

    @Value("${usergroup.edit.missing.role.msg}")
    private String userGroupEditMissingRoleMsg;

    @Value("${cbplan.v4.keyspace}")
    private String cbPlanV4Keyspace;

    @Value("${cbplan.v4.plan.table}")
    private String cbPlanV4PlanTable;

    @Value("${cbplan.v4.usergroup.table}")
    private String cbPlanV4UserGroupTable;

    @Value("${cbplan.v4.lookup.by.org.table}")
    private String cbPlanV4LookupByOrgTable;

    @Value("${cbplan.v4.lookup.by.all.org.table}")
    private String cbPlanV4LookupByAllOrgTable;

    @Value("${cbplan.v4.lookup.by.ministryorstateid.table}")
    private String cbPlanV4LookupByMinistryOrStateIdTable;

    @Value("${cbplan.v4.content.lookup.table}")
    private String cbPlanV4ContentLookupTable;

    @Value("${usergroup.allow.multiple.root.org.ids:false}")
    private boolean userGroupAllowMultipleRootOrgIds;

    @Value("${usergroup.allow.empty.root.org.ids:false}")
    private boolean userGroupAllowEmptyRootOrgIds;

    @Value("${cbplan.content.sync.async:true}")
    private boolean cbPlanContentSyncAsync;

    @Value("${cb.plan.v4.dictionary.redis.cache.ttl.seconds:3600}")
    private int cbPlanV4DictionaryRedisCacheTtlSeconds;

    @Value("${cbplan.v4.retire.ca.linked.warning}")
    private String cbPlanV4CaLinkedRetireWarning;

    @Value("${cbplan.redis.host:localhost}")
    private String cbPlanRedisHost;

    @Value("${cbplan.redis.port:6379}")
    private int cbPlanRedisPort;

    @Value("${cbplan.redis.db.index:0}")
    private int cbPlanRedisDbIndex;

    @Value("${userprofile.redis.host:localhost}")
    private String userProfileRedisHost;

    @Value("${userprofile.redis.port:6379}")
    private int userProfileRedisPort;

    @Value("${userprofile.redis.db.index:0}")
    private int userProfileRedisDbIndex;

    @Value("${extcontent.redis.host:localhost}")
    private String extContentRedisHost;

    @Value("${extcontent.redis.port:6379}")
    private int extContentRedisPort;

    @Value("${extcontent.redis.db.index:0}")
    private int extContentRedisDbIndex;

    @Value("${cbplan.v4.cache.invalidate.async:true}")
    private boolean cbPlanV4CacheInvalidateAsync;

    @Value("${cbpores.service.host}")
    private String cbPoresServiceHost;

    @Value("${cbpores.content.partner.read.endpoint}")
    private String contentPartnerReadEndPoint;

    @Value("${provider.access.settings.max.user.groups:5}")
    private int providerAccessSettingsMaxUserGroups;

    @Value("${provider.access.settings.max.criteria.values:500}")
    private int providerAccessSettingsMaxCriteriaValues;

    @Value("${provider.access.settings.limited.criteria.keys:user,rootorgid,designation}")
    private String providerAccessSettingsLimitedCriteriaKeys;

    @Value("${provider.access.settings.allowed.criteria.keys:user,rootorgid,group,designation,service,batch,cadre,profilestatus}")
    private String providerAccessSettingsAllowedCriteriaKeys;

    @Value("${provider.licence.alert.thresholds:50,75,90,100}")
    private String providerLicenceAlertThresholds;

    @Value("${provider.licence.alert.max.thresholds:5}")
    private int providerLicenceAlertMaxThresholds;

    @Value("${provider.licence.alert.max.recipients:100}")
    private int providerLicenceAlertMaxRecipients;

    @Value("${provider.licence.alert.email.regex}")
    private String providerLicenceAlertEmailRegex;

    public List<String> getCbPlanEnrichedContentFieldsList() {
        return Arrays.asList(cbPlanEnrichedContentFields.split(",", -1));
    }

    public List<String> getProviderAccessSettingsLimitedCriteriaKeysList() {
        return Arrays.asList(providerAccessSettingsLimitedCriteriaKeys.split(",", -1));
    }

    public List<String> getProviderAccessSettingsAllowedCriteriaKeysList() {
        return Arrays.asList(providerAccessSettingsAllowedCriteriaKeys.split(",", -1));
    }

    public List<String> getProviderLicenceAlertThresholdsList() {
        return Arrays.asList(providerLicenceAlertThresholds.split(",", -1));
    }
}
