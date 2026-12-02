package com.igot.cb.cbplan.service.impl.v4;

import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.igot.cb.cache.CbPlanCacheMgrV4;
import com.igot.cb.cache.CbPlanCacheVersions;
import com.igot.cb.cache.CbPlanVersionMgr;
import com.igot.cb.cache.CbExtRedisCacheMgr;
import org.springframework.beans.factory.annotation.Qualifier;
import com.igot.cb.cache.UserGroupCacheMgrV4;
import com.igot.cb.cbplan.service.impl.CbPlanContentLookupServiceV3Impl;
import com.igot.cb.cbplan.service.impl.CbPlanDataTransformServiceV3Impl;
import com.igot.cb.cbplan.service.impl.CbPlanEnrichmentServiceV3Impl;
import com.igot.cb.cassandra.CassandraOperation;
import com.igot.cb.model.ApiRequest;
import com.igot.cb.model.ApiResponse;
import com.igot.cb.model.ApiRespParam;
import com.igot.cb.util.AccessTokenValidator;
import com.igot.cb.util.CbExtServerProperties;
import com.igot.cb.cbplan.util.CbPlanYearUtil;
import com.igot.cb.util.Constants;
import com.igot.cb.util.ProjectUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * Service for CB Plan V4 user dictionary: returns active plans grouped by APAR/non-APAR.
 * Access control is evaluated by resolving userGroupId references (V4) or inline
 * userGroupCriteriaList (V3 plans stored in the same table) against the user's profile.
 *
 * @version 4.0
 */
@Service
@Slf4j
public class CbPlanDictionaryServiceV4Impl {

    private final CassandraOperation cassandraOperation;
    private final CbPlanCacheMgrV4 cbPlanCacheMgrV4;
    private final CbPlanVersionMgr versionMgr;
    private final UserGroupCacheMgrV4 userGroupCacheMgrV4;
    private final AccessTokenValidator accessTokenValidator;
    private final CbExtRedisCacheMgr redisCacheMgr;
    private final CbExtRedisCacheMgr userProfileRedisCacheMgr;
    private final CbExtServerProperties serverProperties;
    private final CbPlanEnrichmentServiceV3Impl enrichmentService;
    private final CbPlanDataTransformServiceV3Impl dataTransformService;
    private final CbPlanContentLookupServiceV3Impl contentLookupService;
    private final ObjectMapper mapper;
    private static final TypeReference<Map<String, Object>> MAP_TYPE_REF = new TypeReference<>() {};

    public CbPlanDictionaryServiceV4Impl(CassandraOperation cassandraOperation,
                                         CbPlanCacheMgrV4 cbPlanCacheMgrV4,
                                         CbPlanVersionMgr versionMgr,
                                         UserGroupCacheMgrV4 userGroupCacheMgrV4,
                                         AccessTokenValidator accessTokenValidator,
                                         @Qualifier("cbPlanRedisCacheMgr") CbExtRedisCacheMgr redisCacheMgr,
                                         @Qualifier("userProfileRedisCacheMgr") CbExtRedisCacheMgr userProfileRedisCacheMgr,
                                         CbExtServerProperties serverProperties,
                                         CbPlanEnrichmentServiceV3Impl enrichmentService,
                                         CbPlanDataTransformServiceV3Impl dataTransformService,
                                         CbPlanContentLookupServiceV3Impl contentLookupService) {
        this.cassandraOperation = cassandraOperation;
        this.cbPlanCacheMgrV4 = cbPlanCacheMgrV4;
        this.versionMgr = versionMgr;
        this.userGroupCacheMgrV4 = userGroupCacheMgrV4;
        this.accessTokenValidator = accessTokenValidator;
        this.redisCacheMgr = redisCacheMgr;
        this.userProfileRedisCacheMgr = userProfileRedisCacheMgr;
        this.serverProperties = serverProperties;
        this.enrichmentService = enrichmentService;
        this.dataTransformService = dataTransformService;
        this.contentLookupService = contentLookupService;
        this.mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    /**
     * Returns the user's accessible active CB Plans grouped by APAR/non-APAR.
     *
     * @param request   API request containing planYear
     * @param authToken authentication token
     * @return ApiResponse with aparPlanList and nonAparPlanList keyed by planYear
     */
    public ApiResponse getCBPlanDictionaryForUser(ApiRequest request, String authToken) {
        log.debug("getCBPlanDictionaryForUser: Entry");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CBPLAN_V4_GET_USER_DICTIONARY);
        String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
        if (StringUtils.isBlank(userId)) {
            log.warn("getCBPlanDictionaryForUser: Invalid or missing token");
            response.getParams().setErr("Invalid or missing authentication token");
            response.setResponseCode(HttpStatus.UNAUTHORIZED);
            return response;
        }
        return getCBPlanDictionaryForUserCommon(userId, request, response);
    }

    public ApiResponse getCBPlanDictionaryForAdmin(String userId, ApiRequest request) {
        log.debug("getCBPlanDictionaryForAdmin: Entry");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CBPLAN_V4_GET_USER_DICTIONARY);
        if (StringUtils.isBlank(userId)) {
            log.warn("getCBPlanDictionaryForAdmin: Missing userId");
            response.getParams().setErr("User ID is required");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return response;
        }
        return getCBPlanDictionaryForUserCommon(userId, request, response);
    }

    public ApiResponse getCBPlanDictionaryForUserCommon(String userId, ApiRequest request, ApiResponse response) {
        try {
            Map<String, Object> requestData = extractRequestData(request);
            String requestedPlanYear = (String) requestData.get(Constants.REQUEST_PARAM_PLAN_YEAR);
            String planYear = resolvePlanYear(requestedPlanYear, response);
            if (Objects.isNull(planYear)) {
                return response;
            }
            Map<String, String> userProfile = buildUserProfile(userId, response);
            if (userProfile.isEmpty()) {
                return response;
            }
            String userOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            if (StringUtils.isBlank(userOrgId)) {
                log.warn("getCBPlanDictionaryForUserCommon: Organisation not found - userId={}", userId);
                response.getParams().setErr("User organisation not found");
                response.getParams().setStatus(Constants.FAILED);
                response.setResponseCode(HttpStatus.BAD_REQUEST);
                return response;
            }
            String cacheKey = Constants.CB_PLAN_V4_REDIS_KEY_PREFIX + userOrgId + ":" + userId + ":" + planYear + ":dict";
            // Snapshot the publish versions before any read so a publish racing this request
            // can only make the entry we write stale, never wrongly fresh.
            CbPlanCacheVersions versions = versionMgr.getVersions(
                    userOrgId, userProfile.get(Constants.MINISTRY_OR_STATE_ID_RQST), planYear);
            Optional<Map<String, Object>> cached = versionMgr.readValidatedDict(cacheKey, versions);
            if (cached.isPresent()) {
                log.info("getCBPlanDictionaryForUserCommon: Cache hit - userId={}, orgId={}, planYear={}", userId, userOrgId, planYear);
                populateResponseFromCache(response, cached.get());
                return response;
            }
            log.info("getCBPlanDictionaryForUserCommon: Cache miss - userId={}, orgId={}, planYear={}", userId, userOrgId, planYear);
            AtomicBoolean isCacheEnabled = new AtomicBoolean(false);
            // Owning-org user-group counters the groups below are read under; stamped onto the cached entry.
            Map<String, Long> ugVersions = new HashMap<>();
            List<Map<String, Object>> activePlans = fetchPlansForUser(userProfile, userOrgId, planYear, isCacheEnabled, versions);
            if (CollectionUtils.isEmpty(activePlans)) {
                log.info("getCBPlanDictionaryForUserCommon: No active plans - userId={}, planYear={}", userId, planYear);
                if (StringUtils.isNotBlank(requestedPlanYear)) {
                    response.getResult().put(planYear, buildYearResult(new LinkedHashMap<>(), new LinkedHashMap<>()));
                    fetchAndAppendPreviousYear(response, userProfile, userOrgId,
                            CbPlanYearUtil.resolvePreviousYear(planYear), ugVersions);
                    response.setParams(new ApiRespParam());
                    response.getParams().setStatus(Constants.SUCCESS);
                    response.setResponseCode(HttpStatus.OK);
                } else {
                    populateEmptyResponse(response, planYear);
                }
                cacheResult(cacheKey, response.getResult(), isCacheEnabled.get(), versions, ugVersions);
                return response;
            }
            Map<String, Map<String, Object>> aparPlanMap = new LinkedHashMap<>();
            Map<String, Map<String, Object>> nonAparPlanMap = new LinkedHashMap<>();
            buildPlanPartitions(activePlans, userProfile, aparPlanMap, nonAparPlanMap, ugVersions);
            Set<String> orgIds = collectCreatedByOrgIds(aparPlanMap, nonAparPlanMap);
            Map<String, Map<String, String>> orgDetailsMap = fetchOrgDetails(orgIds);
            enrichOrgDetails(aparPlanMap, orgDetailsMap);
            enrichOrgDetails(nonAparPlanMap, orgDetailsMap);
            filterLiveContentInPlans(aparPlanMap, nonAparPlanMap);
            Map<String, Object> yearResult = buildYearResult(aparPlanMap, nonAparPlanMap);
            response.getResult().put(planYear, yearResult);
            if (StringUtils.isNotBlank(requestedPlanYear) && aparPlanMap.isEmpty() && nonAparPlanMap.isEmpty()) {
                log.info("getCBPlanDictionaryForUserCommon: Plans found but none accessible - userId={}, planYear={}", userId, planYear);
                fetchAndAppendPreviousYear(response, userProfile, userOrgId,
                        CbPlanYearUtil.resolvePreviousYear(planYear), ugVersions);
            }
            response.setParams(new ApiRespParam());
            response.getParams().setStatus(Constants.SUCCESS);
            response.setResponseCode(HttpStatus.OK);
            cacheResult(cacheKey, response.getResult(), isCacheEnabled.get(), versions, ugVersions);
            log.info("getCBPlanDictionaryForUserCommon: Success - userId={}, planYear={}, aparCount={}, nonAparCount={}",
                    userId, planYear, aparPlanMap.size(), nonAparPlanMap.size());
        } catch (IllegalArgumentException e) {
            log.error("getCBPlanDictionaryForUserCommon: Invalid argument", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Invalid request parameters");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
        } catch (Exception e) {
            log.error("getCBPlanDictionaryForUserCommon: Unexpected error", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Failed to fetch CB Plan dictionary");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    /**
     * Checks whether the given Comprehensive Assessment do_id is linked (via caLinkedId) to any
     * plan the user is eligible for, searching the current financial year then the previous year -
     * unlike getCBPlanDictionaryForUser, this always searches both, since callers here never pass
     * an explicit planYear to opt into the fallback. Reuses the same per-year plan-resolution
     * pipeline (org/ministry scoping, access-control rule evaluation, live-content filtering) and
     * the same per-year Redis cache as the dictionary endpoint, so a warm dictionary cache is
     * reused here too, and a miss here populates the same cache the dictionary endpoint would use.
     *
     * @param doId CA content identifier to check eligibility for
     * @param authToken authentication token
     * @return ApiResponse with result = {eligible: boolean, mandatoryCourses: List<String>}
     */
    public ApiResponse getComprehensiveAssessmentEligibility(String doId, String authToken) {
        log.debug("getComprehensiveAssessmentEligibility: Entry - doId={}", doId);
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CBPLAN_V4_ASSESSMENT_ELIGIBILITY);
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isBlank(userId)) {
                log.warn("getComprehensiveAssessmentEligibility: Invalid or missing token");
                response.getParams().setErr(Constants.ERR_INVALID_OR_MISSING_AUTH_TOKEN);
                response.setResponseCode(HttpStatus.UNAUTHORIZED);
                return response;
            }
            Map<String, String> userProfile = buildUserProfile(userId, response);
            if (userProfile.isEmpty()) {
                return response;
            }
            String userOrgId = userProfile.get(Constants.USER_ROOT_ORG_ID);
            AtomicBoolean isCacheEnabled = new AtomicBoolean(false);
            String currentYear = CbPlanYearUtil.resolveCurrentCalendarPlanYear();
            for (String planYear : List.of(currentYear, CbPlanYearUtil.resolvePreviousYear(currentYear))) {
                Map<String, Object> yearResult = resolveYearResult(userId, userProfile, userOrgId, planYear, isCacheEnabled);
                log.info("yearResult={}, ", yearResult);
                Map<String, Object> match = findPlanByCaLinkedId(yearResult, doId);
                if (Objects.nonNull(match)) {
                    List<String> mandatoryCourseIds = extractMandatoryCourseIds(match);
                    log.info("getComprehensiveAssessmentEligibility: Match found - userId={}, doId={}, planYear={}", userId, doId, planYear);
                    log.info("getComprehensiveAssessmentEligibility: Result - userId={}, doId={}, eligible=true, mandatoryCourses={}", userId, doId, mandatoryCourseIds);
                    response.getResult().put(Constants.ELIGIBLE, true);
                    response.getResult().put(Constants.MANDATORY_COURSES, mandatoryCourseIds);
                    response.setParams(new ApiRespParam());
                    response.getParams().setStatus(Constants.SUCCESS);
                    response.setResponseCode(HttpStatus.OK);
                    return response;
                }
            }
            log.info("getComprehensiveAssessmentEligibility: No match - userId={}, doId={}", userId, doId);
            log.info("getComprehensiveAssessmentEligibility: Result - userId={}, doId={}, eligible=false, mandatoryCourses=[]", userId, doId);
            response.getResult().put(Constants.ELIGIBLE, false);
            response.getResult().put(Constants.MANDATORY_COURSES, List.of());
            response.setParams(new ApiRespParam());
            response.getParams().setStatus(Constants.SUCCESS);
            response.setResponseCode(HttpStatus.OK);
        } catch (Exception e) {
            log.error("getComprehensiveAssessmentEligibility: Unexpected error - doId={}", doId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Failed to check assessment eligibility");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    /**
     * Resolves one year's eligible-plan result via the same pipeline and the same per-year Redis
     * cache key getCBPlanDictionaryForUser's cache-miss path uses - this does not modify or call
     * into that method, it independently drives the same already-existing, already-shared steps
     * (fetchPlansForUser, buildPlanPartitions, org enrichment, live-content filtering) so this is
     * purely additive: getCBPlanDictionaryForUser's own code path is untouched.
     */
    private Map<String, Object> resolveYearResult(String userId, Map<String, String> userProfile,
            String userOrgId, String planYear, AtomicBoolean isCacheEnabled) {
        String cacheKey = Constants.CB_PLAN_V4_REDIS_KEY_PREFIX + userOrgId + ":" + userId + ":" + planYear + ":dict";
        CbPlanCacheVersions versions = versionMgr.getVersions(userOrgId,
                userProfile.get(Constants.MINISTRY_OR_STATE_ID_RQST), planYear);
        Optional<Map<String, Object>> cached = versionMgr.readValidatedDict(cacheKey, versions);
        if (cached.isPresent()) {
            Map<String, Object> cachedResult = cached.get();
            // The dictionary endpoint caches its full result keyed by plan year, while this
            // method normally works with the unwrapped year result.
            Object yearResult = cachedResult.get(planYear);
            if (yearResult instanceof Map<?, ?>) {
                return (Map<String, Object>) yearResult;
            }
            return cachedResult;
        }
        List<Map<String, Object>> activePlans = fetchPlansForUser(userProfile, userOrgId, planYear, isCacheEnabled, versions);
        if (CollectionUtils.isEmpty(activePlans)) {
            return buildYearResult(new LinkedHashMap<>(), new LinkedHashMap<>());
        }
        Map<String, Map<String, Object>> aparPlanMap = new LinkedHashMap<>();
        Map<String, Map<String, Object>> nonAparPlanMap = new LinkedHashMap<>();
        buildPlanPartitions(activePlans, userProfile, aparPlanMap, nonAparPlanMap, new HashMap<>());
        Set<String> orgIds = collectCreatedByOrgIds(aparPlanMap, nonAparPlanMap);
        Map<String, Map<String, String>> orgDetailsMap = fetchOrgDetails(orgIds);
        enrichOrgDetails(aparPlanMap, orgDetailsMap);
        enrichOrgDetails(nonAparPlanMap, orgDetailsMap);
        filterLiveContentInPlans(aparPlanMap, nonAparPlanMap);
        return buildYearResult(aparPlanMap, nonAparPlanMap);
    }

    /**
     * Scans a year's aparPlanList/nonAparPlanList for the plan whose caLinkedId equals doId.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> findPlanByCaLinkedId(Map<String, Object> yearResult, String doId) {
        for (String listKey : List.of(Constants.RESPONSE_KEY_APAR_PLAN_LIST, Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST)) {
            Object listObj = yearResult.get(listKey);
            if (!(listObj instanceof Map)) {
                continue;
            }
            for (Object planObj : ((Map<String, Object>) listObj).values()) {
                if (planObj instanceof Map) {
                    Map<String, Object> plan = (Map<String, Object>) planObj;
                    if (doId.equals(plan.get(Constants.CA_LINKED_ID))) {
                        return plan;
                    }
                }
            }
        }
        return Collections.emptyMap();
    }

    /**
     * Extracts identifiers of contentList entries marked mandatory:true.
     */
    @SuppressWarnings("unchecked")
    private List<String> extractMandatoryCourseIds(Map<String, Object> plan) {
        Object contentListObj = plan.get(Constants.CONTENT_LIST);
        List<String> mandatoryIds = new ArrayList<>();
        if (contentListObj instanceof List) {
            for (Object entryObj : (List<Object>) contentListObj) {
                if (entryObj instanceof Map) {
                    Map<String, Object> entry = (Map<String, Object>) entryObj;
                    if (Boolean.TRUE.equals(entry.get(Constants.MANDATORY)) && entry.get(Constants.IDENTIFIER) != null) {
                        mandatoryIds.add((String) entry.get(Constants.IDENTIFIER));
                    }
                }
            }
        }
        return mandatoryIds;
    }

    /**
     * Resolves the plan year: uses the requested year if valid, otherwise defaults to the current financial year.
     */
    private String resolvePlanYear(String requestedPlanYear, ApiResponse response) {
        if (StringUtils.isBlank(requestedPlanYear)) {
            return CbPlanYearUtil.resolveCurrentFinancialYear();
        }
        String normalized = CbPlanYearUtil.validateAndNormalize(requestedPlanYear);
        if (Objects.isNull(normalized)) {
            log.warn("resolvePlanYear: Invalid format - requested={}", requestedPlanYear);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Invalid planYear format. Expected: YYYY-YY (e.g., '2026-27')");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
            return null;
        }
        return normalized;
    }

    /**
     * Builds the user profile map from Redis cache or Cassandra.
     * Returns an empty map and sets an error on the response when the user is not found.
     */
    private Map<String, String> buildUserProfile(String userId, ApiResponse response) {
        try {
            String cacheKey = Constants.USER + ":basicProfile:" + userId;
            String cachedData = userProfileRedisCacheMgr.getFromCache(cacheKey);
            Map<String, Object> userBasicProfile;
            if (StringUtils.isNotBlank(cachedData)) {
                userBasicProfile = mapper.readValue(cachedData, MAP_TYPE_REF);
                Object profileDetailsValue = userBasicProfile.remove(Constants.PROFILE_DETAILS);
                if (Objects.nonNull(profileDetailsValue)) {
                    userBasicProfile.put(Constants.PROFILE_DETAILS.toLowerCase(), profileDetailsValue);
                }
            } else {
                Map<String, Object> propertiesMap = Map.of(Constants.ID, userId);
                List<String> fields = Arrays.asList(Constants.ID, Constants.ROOT_ORG_ID, Constants.PROFILE_DETAILS);
                List<Map<String, Object>> userList = cassandraOperation.getRecordsByProperties(
                        Constants.KEYSPACE_SUNBIRD, Constants.USER, propertiesMap, fields,
                        serverProperties.getCassandraQueryLimitPrimaryKey());
                if (CollectionUtils.isEmpty(userList)) {
                    log.warn("buildUserProfile: User not found - userId={}", userId);
                    response.getParams().setStatus(Constants.FAILED);
                    response.getParams().setErr("User does not exist");
                    response.setResponseCode(HttpStatus.BAD_REQUEST);
                    return Map.of();
                }
                userBasicProfile = userList.get(0);
            }
            Map<String, String> userProfile = new HashMap<>();
            userProfile.put(Constants.USER, userId);
            userProfile.put(Constants.USER_ROOT_ORG_ID, (String) userBasicProfile.get(Constants.ROOT_ORG_ID));
            Object rawProfileDetails = userBasicProfile.get(Constants.PROFILE_DETAILS.toLowerCase());
            if (Objects.nonNull(rawProfileDetails)) {
                Map<String, Object> profileDetails = parseProfileDetails(rawProfileDetails);
                if (MapUtils.isNotEmpty(profileDetails)) {
                    extractProfessionalDetails(userProfile, profileDetails);
                    extractCadreDetails(userProfile, profileDetails);
                    userProfile.put(Constants.PROFILE_STATUS_LOWER_KEY,
                            (String) profileDetails.get(Constants.PROFILE_STATUS_KEY));
                    enrichmentService.extractMinistryOrStateDetails(userProfile, profileDetails);
                }
            }
            log.debug("buildUserProfile: Profile built - userId={}, orgId={}", userId,
                    userProfile.get(Constants.USER_ROOT_ORG_ID));
            return userProfile;
        } catch (JsonProcessingException e) {
            log.error("buildUserProfile: JSON parsing failed - userId={}", userId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Error parsing user profile data");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            return Map.of();
        } catch (Exception e) {
            log.error("buildUserProfile: Error building user profile - userId={}", userId, e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Error fetching user profile");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            return Map.of();
        }
    }

    private Map<String, Object> parseProfileDetails(Object rawValue) throws JsonProcessingException {
        if (rawValue instanceof String str && StringUtils.isNotBlank(str)) {
            return mapper.readValue(str, MAP_TYPE_REF);
        } else if (rawValue instanceof Map<?, ?>) {
            return (Map<String, Object>) rawValue;
        }
        return Map.of();
    }

    private void extractProfessionalDetails(Map<String, String> userProfile, Map<String, Object> profileDetails) {
        Object professionalDetailsObj = profileDetails.get(Constants.PROFESSIONAL_DETAILS);
        if (!(professionalDetailsObj instanceof List<?>) || ((List<?>) professionalDetailsObj).isEmpty()) {
            return;
        }
        List<?> rawList = (List<?>) professionalDetailsObj;
        Object firstItem = rawList.get(0);
        if (firstItem instanceof Map<?, ?> detailsMap) {
            userProfile.put(Constants.DESIGNATION, (String) detailsMap.get(Constants.DESIGNATION));
            userProfile.put(Constants.GROUP, (String) detailsMap.get(Constants.GROUP));
        }
    }

    private void extractCadreDetails(Map<String, String> userProfile, Map<String, Object> profileDetails) {
        Object cadreDetailsObj = profileDetails.get(Constants.CADRE_DETAILS);
        boolean centralDeputation = false;
        if (cadreDetailsObj instanceof Map<?, ?> cadreMap) {
            userProfile.put(Constants.CADRE, (String) cadreMap.get(Constants.CADRE_NAME));
            userProfile.put(Constants.SERVICE, (String) cadreMap.get(Constants.CIVIL_SERVICE_NAME));
            if (cadreMap.containsKey(Constants.CADRE_BATCH)) {
                userProfile.put(Constants.BATCH, String.valueOf(cadreMap.get(Constants.CADRE_BATCH)));
            }
            if (cadreMap.containsKey(Constants.CENTRAL_DEPUTATION)) {
                centralDeputation = Boolean.TRUE.equals(cadreMap.get(Constants.CENTRAL_DEPUTATION));
            }
        }
        userProfile.put(Constants.CENTRAL_DEPUTATION_LOWER_KEY, String.valueOf(centralDeputation));
    }

    /**
     * Fetches active LIVE CB Plans for the user's org (and ministry if applicable).
     * Uses the same V3 lookup tables since V4 plans are stored there too.
     */
    private List<Map<String, Object>> fetchPlansForUser(Map<String, String> userProfile, String userOrgId,
                                                        String planYear, AtomicBoolean isCacheEnabled,
                                                        CbPlanCacheVersions versions) {
        List<Map<String, Object>> orgPlans = cbPlanCacheMgrV4.getCbPlanForAllAndOrgId(userOrgId, planYear,
                isCacheEnabled, versions);
        String ministryOrStateId = userProfile.get(Constants.MINISTRY_OR_STATE_ID_RQST);
        if (StringUtils.isBlank(ministryOrStateId)) {
            return orgPlans;
        }
        log.info("fetchPlansForUser: Fetching ministry plans - ministryOrStateId={}", ministryOrStateId);
        String ministryStamp = Objects.isNull(versions) ? null : String.valueOf(versions.ministryVersion());
        List<Map<String, Object>> ministryPlans = cbPlanCacheMgrV4.getCbPlanForMinistryOrStateId(ministryOrStateId,
                planYear, ministryStamp);
        return dataTransformService.mergePlanLists(orgPlans, ministryPlans);
    }

    /**
     * Pre-fetches all V4 userGroupIds referenced across the plan list, grouped by each plan's
     * creator orgId (orgidlist[0]). User groups are partitioned by their creator org in Cassandra,
     * so the lookup must use the plan's orgId, not the requesting user's orgId.
     */
    private Map<String, Map<String, Object>> batchFetchUserGroupsForPlans(List<Map<String, Object>> plans,
                                                                          Map<String, Map<String, Object>> parsedContextData,
                                                                          Map<String, Long> ugVersions) {
        Map<String, Set<String>> orgToGroupIds = new HashMap<>();
        for (Map<String, Object> plan : plans) {
            String planOrgId = extractCreatedByOrgId(plan);
            if (StringUtils.isBlank(planOrgId)) {
                continue;
            }
            Set<String> groupIds = new HashSet<>();
            collectV4UserGroupIds(plan, groupIds, parsedContextData);
            if (CollectionUtils.isNotEmpty(groupIds)) {
                orgToGroupIds.computeIfAbsent(planOrgId, k -> new HashSet<>()).addAll(groupIds);
            }
        }
        if (orgToGroupIds.isEmpty()) {
            return Collections.emptyMap();
        }
        int totalGroups = orgToGroupIds.values().stream().mapToInt(Set::size).sum();
        log.debug("batchFetchUserGroupsForPlans: Pre-fetching {} user groups across {} plan orgIds",
                totalGroups, orgToGroupIds.size());
        // Snapshot the owning orgs' user-group counters before reading the groups, so a group edit
        // racing this request can only make the entry we cache stale, never wrongly fresh. An org
        // already snapshotted by an earlier pass of the same request keeps its earlier (older) value.
        versionMgr.getUserGroupVersions(orgToGroupIds.keySet()).forEach(ugVersions::putIfAbsent);
        Map<String, Map<String, Object>> groups = new HashMap<>();
        for (Map.Entry<String, Set<String>> entry : orgToGroupIds.entrySet()) {
            userGroupCacheMgrV4.fetchUserGroupsByIds(
                            new ArrayList<>(entry.getValue()), entry.getKey())
                    .forEach((id, group) -> groups.put(id, new HashMap<>(group)));
        }
        normalizeCriteriaKeysInGroups(groups);
        return groups;
    }

    private void collectV4UserGroupIds(Map<String, Object> plan, Set<String> userGroupIds,
                                        Map<String, Map<String, Object>> parsedContextData) {
        String planId = (String) plan.get(Constants.PLAN_ID);
        Map<String, Object> contextData = parsedContextData.get(planId);
        if (MapUtils.isEmpty(contextData)) {
            return;
        }
        Object accessControlObj = contextData.get(Constants.ACCESS_CONTROL);
        if (!(accessControlObj instanceof Map<?, ?>)) {
            return;
        }
        Object userGroupsObj = ((Map<?, ?>) accessControlObj).get(Constants.USER_GROUPS);
        if (!(userGroupsObj instanceof List<?>)) {
            return;
        }
        for (Object userGroupObj : (List<?>) userGroupsObj) {
            if (userGroupObj instanceof Map<?, ?> userGroupMap) {
                String id = (String) userGroupMap.get(Constants.USER_GROUP_ID);
                if (StringUtils.isNotBlank(id)) {
                    userGroupIds.add(id);
                }
            }
        }
    }

    /**
     * Iterates all plans, evaluates access control, and partitions them into APAR and non-APAR maps.
     */
    private void processPlans(List<Map<String, Object>> plans,
                              Map<String, String> userProfile,
                              Map<String, Map<String, Object>> prefetchedUserGroups,
                              Map<String, Map<String, Object>> parsedContextData,
                              Map<String, Map<String, Object>> aparPlanMap,
                              Map<String, Map<String, Object>> nonAparPlanMap) {
        for (Map<String, Object> plan : plans) {
            try {
                if (!evaluateAccessControl(plan, userProfile, prefetchedUserGroups, parsedContextData)) {
                    continue;
                }
                String planId = (String) plan.get(Constants.PLAN_ID);
                boolean isApar = Boolean.TRUE.equals(plan.get(Constants.IS_APAR));
                Map<String, Object> planEntry = buildPlanEntry(plan);
                if (isApar) {
                    aparPlanMap.put(planId, planEntry);
                } else {
                    nonAparPlanMap.put(planId, planEntry);
                }
            } catch (Exception e) {
                log.error("processPlans: Failed to process plan={}", plan.get(Constants.PLAN_ID), e);
            }
        }
    }

    /**
     * Evaluates whether the user has access to a plan.
     * Detects V3 inline format vs V4 userGroupId references and dispatches accordingly.
     */
    private boolean evaluateAccessControl(Map<String, Object> plan,
                                          Map<String, String> userProfile,
                                              Map<String, Map<String, Object>> prefetchedUserGroups,
                                          Map<String, Map<String, Object>> parsedContextData) {
        String planId = (String) plan.get(Constants.PLAN_ID);
        if (!parsedContextData.containsKey(planId)) {
            return Objects.isNull(plan.get(Constants.CONTEXT_DATA_REQUEST));
        }
        Map<String, Object> contextData = parsedContextData.get(planId);
        if (MapUtils.isEmpty(contextData)) {
            return true;
        }
        Object accessControlObj = contextData.get(Constants.ACCESS_CONTROL);
        if (!(accessControlObj instanceof Map<?, ?>)) {
            return false;
        }
        Object userGroupsObj = ((Map<?, ?>) accessControlObj).get(Constants.USER_GROUPS);
        if (!(userGroupsObj instanceof List<?> rawList) || rawList.isEmpty()) {
            return false;
        }
        List<Map<String, Object>> userGroups = castToMapList(rawList);
        boolean hasV4Format = userGroups.stream().anyMatch(g -> g.containsKey(Constants.USER_GROUP_ID));
        if (hasV4Format) {
            return evaluateV4UserGroups(userGroups, userProfile, prefetchedUserGroups);
        }
        return evaluateV3InlineCriteria(userGroups, userProfile);
    }

    /**
     * Evaluates V4 access control by matching each referenced user group's criteria against the user's profile.
     * A user has access if they match ALL criteria in at least ONE user group (OR-across-groups, AND-within-group).
     */
    private boolean evaluateV4UserGroups(List<Map<String, Object>> userGroups,
                                         Map<String, String> userProfile,
                                         Map<String, Map<String, Object>> prefetchedUserGroups) {
        for (Map<String, Object> userGroup : userGroups) {
            String userGroupId = (String) userGroup.get(Constants.USER_GROUP_ID);
            if (StringUtils.isNotBlank(userGroupId)) {
                Map<String, Object> groupEntity = prefetchedUserGroups.get(userGroupId);
                if (MapUtils.isNotEmpty(groupEntity)) {
                    if (matchesUserGroupCriteria(groupEntity, userProfile)) {
                        return true;
                    }
                } else {
                    log.debug("evaluateV4UserGroups: User group not found - userGroupId={}", userGroupId);
                }
            }
        }
        return false;
    }

    /**
     * Checks whether the user's profile satisfies all criteria declared in the user group entity.
     */
    private boolean matchesUserGroupCriteria(Map<String, Object> groupEntity, Map<String, String> userProfile) {
        List<Map<String, Set<String>>> criteriaList =
                (List<Map<String, Set<String>>>) groupEntity.get(Constants.COL_CRITERIA);
        if (CollectionUtils.isEmpty(criteriaList)) {
            return false;
        }
        for (Map<String, Set<String>> criteriaEntry : criteriaList) {
            if (!matchesSingleGroupCriteria(criteriaEntry, userProfile)) {
                return false;
            }
        }
        return true;
    }

    private boolean matchesSingleGroupCriteria(Map<String, Set<String>> criteriaEntry,
                                               Map<String, String> userProfile) {
        for (Map.Entry<String, Set<String>> entry : criteriaEntry.entrySet()) {
            String criteriaKey = entry.getKey();
            Set<String> allowedValues = entry.getValue();
            if (CollectionUtils.isEmpty(allowedValues)) {
                return serverProperties.isUserGroupAllowEmptyRootOrgIds()
                        && Constants.ROOT_ORG_ID.equalsIgnoreCase(criteriaKey);
            }
            if (Constants.CENTRAL_DEPUTATION_LOWER_KEY.equals(criteriaKey)) {
                boolean expected = Boolean.parseBoolean(allowedValues.iterator().next());
                boolean actual = Boolean.parseBoolean(
                        userProfile.getOrDefault(Constants.CENTRAL_DEPUTATION_LOWER_KEY, "false"));
                if (expected != actual) {
                    return false;
                }
                continue;
            }
            String actualValue = userProfile.get(criteriaKey);
            if (Objects.isNull(actualValue)) {
                return false;
            }
            if (!allowedValues.contains(actualValue.toLowerCase())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Evaluates V3 inline access control criteria against the user's profile.
     */
    private boolean evaluateV3InlineCriteria(List<Map<String, Object>> userGroups, Map<String, String> userProfile) {
        for (Map<String, Object> userGroup : userGroups) {
            if (matchesV3UserGroup(userGroup, userProfile)) {
                return true;
            }
        }
        return false;
    }

    private boolean matchesV3UserGroup(Map<String, Object> userGroup, Map<String, String> userProfile) {
        List<Map<String, Object>> criteriaList =
                (List<Map<String, Object>>) userGroup.get(Constants.USER_GROUP_CRITERIA_LIST);
        if (CollectionUtils.isEmpty(criteriaList)) {
            return false;
        }
        for (Map<String, Object> criteria : criteriaList) {
            if (!matchesV3Criteria(criteria, userProfile)) {
                return false;
            }
        }
        return true;
    }

    private boolean matchesV3Criteria(Map<String, Object> criteria, Map<String, String> userProfile) {
        String criteriaKey = (String) criteria.get(Constants.CRITERIA_KEY);
        Object rawCriteriaValue = criteria.get(Constants.CRITERIA_VALUE);
        if (Constants.CENTRAL_DEPUTATION_LOWER_KEY.equals(criteriaKey)) {
            String firstValue = rawCriteriaValue instanceof Set<?> s && !s.isEmpty()
                    ? (String) s.iterator().next()
                    : String.valueOf(rawCriteriaValue);
            boolean expected = Boolean.parseBoolean(firstValue);
            boolean actual = Boolean.parseBoolean(
                    userProfile.getOrDefault(Constants.CENTRAL_DEPUTATION_LOWER_KEY, "false"));
            return expected == actual;
        }
        if (!(rawCriteriaValue instanceof Set<?> expectedSet) || expectedSet.isEmpty()) {
            return false;
        }
        String actualValue = userProfile.get(criteriaKey);
        if (Objects.isNull(actualValue)) {
            return false;
        }
        return ((Set<String>) expectedSet).contains(actualValue.toLowerCase());
    }

    /**
     * Builds the plan entry map for the dictionary response.
     * ContentList items stored as JSON strings are parsed back to {identifier, mandatory} objects.
     */
    private Map<String, Object> buildPlanEntry(Map<String, Object> plan) {
        Map<String, Object> entry = new LinkedHashMap<>();
        String planId = (String) plan.get(Constants.PLAN_ID);
        entry.put(Constants.PLAN_ID, planId);
        entry.put(Constants.NAME, plan.get(Constants.NAME));
        entry.put(Constants.END_DATE_REQUEST, plan.get(Constants.END_DATE_REQUEST));
        entry.put(Constants.PLAN_TYPE, plan.get(Constants.PLAN_TYPE));
        entry.put(Constants.CONTENT_LIST, parseContentList(plan.get(Constants.CONTENT_LIST)));
        entry.put(Constants.CA_LINKED_ID, plan.get(Constants.CA_LINKED_ID_DB));
        String createdByOrgId = extractCreatedByOrgId(plan);
        entry.put(Constants.CREATED_BY_ORG_ID, createdByOrgId);
        entry.put(Constants.CREATED_BY_ORG_NAME, null);
        entry.put(Constants.CREATED_BY_ORG_LOGO, null);
        return entry;
    }

    private String extractCreatedByOrgId(Map<String, Object> plan) {
        Object orgIdListObj = plan.get(Constants.ORG_ID_LIST);
        if (orgIdListObj instanceof List<?> rawList && !rawList.isEmpty()) {
            return (String) rawList.get(0);
        }
        return null;
    }

    /**
     * Parses the contentList stored in Cassandra.
     * BACKWARD COMPATIBLE: Handles both old (JSON strings/plain IDs) and new (nested objects) formats.
     * - If already objects → return as-is
     * - If JSON strings → parse to objects
     * - If plain strings → convert to objects with mandatory=false
     *
     * @param contentListObj contentList from Cassandra
     * @return list of V4 content objects with identifier and mandatory fields
     */
    private List<Map<String, Object>> parseContentList(Object contentListObj) {
        if (!(contentListObj instanceof List<?> rawList) || rawList.isEmpty()) {
            return Collections.emptyList();
        }
        if (isAlreadyObjectFormat(rawList)) {
            log.debug("ContentList already in object format, skipping transformation");
            return (List<Map<String, Object>>) rawList;
        }
        log.debug("ContentList in old format, applying transformation");
        List<Map<String, Object>> result = new ArrayList<>();
        for (Object item : rawList) {
            if (Objects.isNull(item)) {
                continue;
            }
            result.add(toContentItem(String.valueOf(item)));
        }
        return result;
    }

    /**
     * Collects all unique createdByOrgId values across both plan maps for batch org-name lookup.
     */
    private Set<String> collectCreatedByOrgIds(Map<String, Map<String, Object>> aparPlanMap,
                                               Map<String, Map<String, Object>> nonAparPlanMap) {
        Set<String> orgIds = new HashSet<>();
        collectOrgIdsFromMap(aparPlanMap, orgIds);
        collectOrgIdsFromMap(nonAparPlanMap, orgIds);
        return orgIds;
    }

    private void collectOrgIdsFromMap(Map<String, Map<String, Object>> planMap, Set<String> orgIds) {
        for (Map<String, Object> entry : planMap.values()) {
            String orgId = (String) entry.get(Constants.CREATED_BY_ORG_ID);
            if (StringUtils.isNotBlank(orgId)) {
                orgIds.add(orgId);
            }
        }
    }

    /**
     * Batch fetches org details (name and logo) for the given org IDs using a single Cassandra IN query.
     *
     * @param orgIds org IDs to resolve
     * @return map of orgId to org details (name, logo); missing entries for orgs not found
     */
    private Map<String, Map<String, String>> fetchOrgDetails(Set<String> orgIds) {
        if (CollectionUtils.isEmpty(orgIds)) {
            return Collections.emptyMap();
        }
        Map<String, Map<String, String>> orgDetailsMap = new HashMap<>();
        try {
            Map<String, Object> queryMap = Map.of(Constants.ID, new ArrayList<>(orgIds));
            List<Map<String, Object>> orgList = cassandraOperation.getRecordsByProperties(
                    Constants.KEYSPACE_SUNBIRD, Constants.ORG_TABLE, queryMap,
                    List.of(Constants.ID, Constants.ORG_NAME, Constants.LOGO), null);
            if (CollectionUtils.isNotEmpty(orgList)) {
                for (Map<String, Object> org : orgList) {
                    String id = (String) org.get(Constants.ID);
                    String name = (String) org.get(Constants.ORG_NAME);
                    String logo = (String) org.get(Constants.LOGO);
                    if (StringUtils.isNotBlank(id)) {
                        Map<String, String> details = new HashMap<>();
                        details.put(Constants.ORG_NAME, name);
                        details.put(Constants.LOGO, logo);
                        orgDetailsMap.put(id, details);
                    }
                }
            }
            log.debug("fetchOrgDetails: Resolved {} org details for {} org IDs", orgDetailsMap.size(), orgIds.size());
        } catch (Exception e) {
            log.error("fetchOrgDetails: Failed to batch fetch org details for {} orgs", orgIds.size(), e);
        }
        return orgDetailsMap;
    }

    /**
     * Enriches plan entries in the given map with resolved org names and logos.
     */
    private void enrichOrgDetails(Map<String, Map<String, Object>> planMap, Map<String, Map<String, String>> orgDetailsMap) {
        for (Map<String, Object> entry : planMap.values()) {
            String orgId = (String) entry.get(Constants.CREATED_BY_ORG_ID);
            if (StringUtils.isNotBlank(orgId) && orgDetailsMap.containsKey(orgId)) {
                Map<String, String> orgDetails = orgDetailsMap.get(orgId);
                entry.put(Constants.CREATED_BY_ORG_NAME, orgDetails.get(Constants.ORG_NAME));
                entry.put(Constants.CREATED_BY_ORG_LOGO, orgDetails.get(Constants.LOGO));
            }
        }
    }

    /**
     * Builds the plan-year result map with counts and plan lists.
     */
    private Map<String, Object> buildYearResult(Map<String, Map<String, Object>> aparPlanMap,
                                                Map<String, Map<String, Object>> nonAparPlanMap) {
        Map<String, Object> yearResult = new LinkedHashMap<>();
        yearResult.put(Constants.RESPONSE_KEY_APAR_PLAN_COUNT, aparPlanMap.size());
        yearResult.put(Constants.RESPONSE_KEY_APAR_PLAN_LIST, aparPlanMap);
        yearResult.put(Constants.RESPONSE_KEY_NON_APAR_PLAN_COUNT, nonAparPlanMap.size());
        yearResult.put(Constants.RESPONSE_KEY_NON_APAR_PLAN_LIST, nonAparPlanMap);
        return yearResult;
    }

    private void populateEmptyResponse(ApiResponse response, String planYear) {
        response.getResult().put(planYear, buildYearResult(new LinkedHashMap<>(), new LinkedHashMap<>()));
        response.setParams(new ApiRespParam());
        response.getParams().setStatus(Constants.SUCCESS);
        response.setResponseCode(HttpStatus.OK);
    }

    /**
     * Copies an already-validated cached dictionary (the {@code _cv} stamp has been stripped by
     * {@link CbPlanVersionMgr}) into the response, so the API payload is identical to a fresh build.
     */
    private void populateResponseFromCache(ApiResponse response, Map<String, Object> cachedResult) {
        response.getResult().putAll(cachedResult);
        response.setParams(new ApiRespParam());
        response.getParams().setStatus(Constants.SUCCESS);
        response.setResponseCode(HttpStatus.OK);
    }

    /**
     * Caches the dictionary result stamped with the publish versions it was built from. The
     * stamp is added to a copy, so {@code result} (still referenced by the API response) is
     * never mutated.
     */
    private void cacheResult(String cacheKey, Map<String, Object> result, boolean isCacheEnabled,
                             CbPlanCacheVersions versions, Map<String, Long> ugVersions) {
        if (!isCacheEnabled) {
            return;
        }
        try {
            String json = mapper.writeValueAsString(versionMgr.stamp(result, versions, ugVersions));
            redisCacheMgr.putInCache(cacheKey, json, serverProperties.getCbPlanV4DictionaryRedisCacheTtlSeconds());
            log.debug("cacheResult: Cached dictionary result - key={}", cacheKey);
        } catch (JsonProcessingException e) {
            log.warn("cacheResult: Failed to serialize result for caching - key={}", cacheKey, e);
        }
    }

    private Map<String, Object> parseContextDataObj(Object contextDataObj) throws JsonProcessingException {
        if (contextDataObj instanceof String str && StringUtils.isNotBlank(str)) {
            return mapper.readValue(str, MAP_TYPE_REF);
        } else if (contextDataObj instanceof Map<?, ?>) {
            return (Map<String, Object>) contextDataObj;
        }
        return Map.of();
    }

    /**
     * Extracts request data map from ApiRequest with type safety.
     * Suppresses unchecked warning as this is a controlled cast of the request object.
     */
    private Map<String, Object> extractRequestData(ApiRequest request) {
        if (request.getRequest() instanceof Map<?, ?> requestMap) {
            return (Map<String, Object>) requestMap;
        }
        return new HashMap<>();
    }

    /**
     * Safely casts a raw list to List<Map<String, Object>>.
     * Suppresses unchecked warning at a single controlled location.
     */
    private List<Map<String, Object>> castToMapList(List<?> rawList) {
        return (List<Map<String, Object>>) rawList;
    }


    /**
     * Checks if contentList is already in the new object format (post-migration).
     * Returns true if first item is a Map with "identifier" key.
     *
     * @param rawList list to check
     * @return true if already object format, false if old string format
     */
    private boolean isAlreadyObjectFormat(List<?> rawList) {
        if (CollectionUtils.isEmpty(rawList)) {
            return false;
        }
        Object firstItem = rawList.get(0);
        if (firstItem instanceof Map<?, ?> firstMap) {
            return firstMap.containsKey(Constants.IDENTIFIER);
        }
        return false;
    }

    /**
     * Fetches plans for the previous year and appends the result to the response.
     * If no plans are found for the previous year, an empty entry is still added.
     */
    private void fetchAndAppendPreviousYear(ApiResponse response, Map<String, String> userProfile,
                                            String userOrgId, String previousYear, Map<String, Long> ugVersions) {
        AtomicBoolean prevCacheEnabled = new AtomicBoolean(false);
        CbPlanCacheVersions prevVersions = versionMgr.getVersions(userOrgId,
                userProfile.get(Constants.MINISTRY_OR_STATE_ID_RQST), previousYear);
        List<Map<String, Object>> prevPlans = fetchPlansForUser(userProfile, userOrgId, previousYear, prevCacheEnabled,
                prevVersions);
        if (CollectionUtils.isEmpty(prevPlans)) {
            log.info("fetchAndAppendPreviousYear: No plans found - previousYear={}", previousYear);
            response.getResult().put(previousYear, buildYearResult(new LinkedHashMap<>(), new LinkedHashMap<>()));
            return;
        }
        Map<String, Map<String, Object>> aparPlanMap = new LinkedHashMap<>();
        Map<String, Map<String, Object>> nonAparPlanMap = new LinkedHashMap<>();
        buildPlanPartitions(prevPlans, userProfile, aparPlanMap, nonAparPlanMap, ugVersions);
        Set<String> orgIds = collectCreatedByOrgIds(aparPlanMap, nonAparPlanMap);
        Map<String, Map<String, String>> orgDetailsMap = fetchOrgDetails(orgIds);
        enrichOrgDetails(aparPlanMap, orgDetailsMap);
        enrichOrgDetails(nonAparPlanMap, orgDetailsMap);
        filterLiveContentInPlans(aparPlanMap, nonAparPlanMap);
        response.getResult().put(previousYear, buildYearResult(aparPlanMap, nonAparPlanMap));
        log.info("fetchAndAppendPreviousYear: previousYear={}, aparCount={}, nonAparCount={}",
                previousYear, aparPlanMap.size(), nonAparPlanMap.size());
    }

    /**
     * Parses contextData for every plan once and returns the results keyed by planId.
     * Plans whose contextData fails to parse are excluded — evaluateAccessControl treats
     * absence as a parse error and denies access for that plan.
     */
    private Map<String, Map<String, Object>> parseContextDataForPlans(List<Map<String, Object>> plans) {
        Map<String, Map<String, Object>> result = new HashMap<>();
        for (Map<String, Object> plan : plans) {
            String planId = (String) plan.get(Constants.PLAN_ID);
            Object contextDataObj = plan.get(Constants.CONTEXT_DATA_REQUEST);
            if (StringUtils.isBlank(planId) || Objects.isNull(contextDataObj)) {
                continue;
            }
            try {
                Map<String, Object> parsed = parseContextDataObj(contextDataObj);
                normalizeV3CriteriaKeyValues(parsed);
                result.put(planId, parsed);
            } catch (JsonProcessingException e) {
                log.debug("parseContextDataForPlans: Failed to parse contextData for planId={}", planId, e);
            }
        }
        return result;
    }

    /**
     * Converts a raw content list entry to a V4 content item map without exception-as-control-flow.
     * V3 plain IDs (e.g. {@code do_123}) are detected by the absence of a leading '{' and returned
     * as {@code {identifier, mandatory=false}} with no Jackson call.
     * V4 JSON objects are parsed; if they carry an {@code identifier} key they are returned as-is,
     * otherwise fall back to plain-ID form.
     *
     * @param itemStr string representation of one content list entry
     * @return content item with at minimum identifier and mandatory fields
     */
    private Map<String, Object> toContentItem(String itemStr) {
        try {
            Object parsed = mapper.readValue(itemStr, Object.class);
            if (parsed instanceof Map<?, ?> parsedMap && parsedMap.containsKey(Constants.IDENTIFIER)) {
                return (Map<String, Object>) parsedMap;
            }
        } catch (JsonProcessingException e) {
            log.debug("toContentItem: not valid JSON, treating as plain ID - item={}", itemStr);
        }
        return buildPlainContentItem(itemStr);
    }

    /**
     * Builds a minimal content item map for a plain identifier with {@code mandatory=false}.
     *
     * @param identifier content identifier
     * @return map with identifier and mandatory fields
     */
    private Map<String, Object> buildPlainContentItem(String identifier) {
        Map<String, Object> item = new HashMap<>();
        item.put(Constants.IDENTIFIER, identifier);
        item.put(Constants.MANDATORY, false);
        return item;
    }

    private void buildPlanPartitions(List<Map<String, Object>> plans,
                                     Map<String, String> userProfile,
                                     Map<String, Map<String, Object>> aparPlanMap,
                                     Map<String, Map<String, Object>> nonAparPlanMap,
                                     Map<String, Long> ugVersions) {
        Map<String, Map<String, Object>> parsedContextData = parseContextDataForPlans(plans);
        Map<String, Map<String, Object>> prefetchedUserGroups = batchFetchUserGroupsForPlans(plans, parsedContextData,
                ugVersions);
        processPlans(plans, userProfile, prefetchedUserGroups, parsedContextData, aparPlanMap, nonAparPlanMap);
    }

    /**
     * Normalizes criteria map keys to lowercase-trimmed form in all fetched V4 user groups once,
     * so {@code matchesSingleGroupCriteria} can look up keys directly without per-call allocation.
     *
     * @param groups mutable map of userGroupId → group entity returned by the lookup service
     */
    private void normalizeCriteriaKeysInGroups(Map<String, Map<String, Object>> groups) {
        for (Map<String, Object> group : groups.values()) {
            Object criteriaObj = group.get(Constants.COL_CRITERIA);
            if (!(criteriaObj instanceof List<?> rawList) || rawList.isEmpty()) {
                continue;
            }
            List<Map<String, Set<String>>> normalized = new ArrayList<>(rawList.size());
            for (Object item : rawList) {
                if (!(item instanceof Map<?, ?> criteriaMap)) {
                    continue;
                }
                Map<String, Set<String>> normalizedEntry = new LinkedHashMap<>(criteriaMap.size());
                for (Map.Entry<?, ?> entry : criteriaMap.entrySet()) {
                    String normalizedKey = entry.getKey().toString().toLowerCase().trim();
                    normalizedEntry.put(normalizedKey, buildNormalizedValueSet(entry.getValue()));
                }
                normalized.add(normalizedEntry);
            }
            group.put(Constants.COL_CRITERIA, normalized);
        }
    }

    /**
     * Normalizes V3 criteriaKey values to lowercase-trimmed form in parsed contextData once,
     * so {@code matchesV3Criteria} can use the key directly without per-call allocation.
     *
     * @param contextData mutable contextData map parsed from the plan's contextData JSON
     */
    private void normalizeV3CriteriaKeyValues(Map<String, Object> contextData) {
        Object accessControlObj = contextData.get(Constants.ACCESS_CONTROL);
        if (!(accessControlObj instanceof Map<?, ?> accessControl)) {
            return;
        }
        Object userGroupsObj = accessControl.get(Constants.USER_GROUPS);
        if (!(userGroupsObj instanceof List<?> userGroupsList)) {
            return;
        }
        for (Object userGroupObj : userGroupsList) {
            if (userGroupObj instanceof Map<?, ?> userGroup) {
                normalizeUserGroupCriteria(userGroup);
            }
        }
    }

    private void normalizeUserGroupCriteria(Map<?, ?> userGroup) {
        Object criteriaListObj = userGroup.get(Constants.USER_GROUP_CRITERIA_LIST);
        if (!(criteriaListObj instanceof List<?> criteriaList)) {
            return;
        }
        for (Object criteriaObj : criteriaList) {
            if (!(criteriaObj instanceof Map<?, ?> criteria)
                    || !(criteria.get(Constants.CRITERIA_KEY) instanceof String criteriaKey)) {
                continue;
            }
            Map<String, Object> criteriaMap = (Map<String, Object>) criteria;
            criteriaMap.put(Constants.CRITERIA_KEY, criteriaKey.toLowerCase().trim());
            criteriaMap.put(Constants.CRITERIA_VALUE, buildNormalizedValueSet(criteriaMap.get(Constants.CRITERIA_VALUE)));
        }
    }

    /**
     * Converts a raw criteria value (List or scalar) to a lowercase-trimmed Set<String>
     * for O(1) contains lookups during criteria evaluation, replacing the per-call stream pipeline.
     *
     * @param rawValue raw value from Cassandra or Jackson (may be List, String, or Boolean)
     * @return set of lowercase-trimmed string values; empty set if null
     */
    private Set<String> buildNormalizedValueSet(Object rawValue) {
        if (rawValue instanceof Collection<?> col) {
            Set<String> result = new HashSet<>(col.size());
            for (Object v : col) {
                if (v != null) {
                    result.add(v.toString().toLowerCase());
                }
            }
            return result;
        }
        if (rawValue != null) {
            return Collections.singleton(rawValue.toString().toLowerCase());
        }
        return Collections.emptySet();
    }

    /**
     * Strips the caLinkedId from plans whose caLinkedId resolves to a non-Live status.
     * The plan itself is kept and shown to the user — only the stale CA link is removed.
     * Plans with a null/blank caLinkedId are untouched — they are valid training plans with no CA link.
     * Each unique caLinkedId is resolved exactly once via extended content read.
     */
    private void filterLiveContentInPlans(Map<String, Map<String, Object>> aparPlanMap,
                                           Map<String, Map<String, Object>> nonAparPlanMap) {
        Set<String> caIds = Stream.concat(aparPlanMap.values().stream(), nonAparPlanMap.values().stream())
                .map(e -> e.get(Constants.CA_LINKED_ID))
                .filter(String.class::isInstance)
                .map(String.class::cast)
                .filter(StringUtils::isNotBlank)
                .collect(Collectors.toSet());
        Set<String> liveIds = caIds.isEmpty() ? Collections.emptySet() : resolveLiveCaLinkedIds(caIds);
        log.debug("filterLiveContentInPlans: liveCount={}, totalCount={}", liveIds.size(), caIds.size());
        aparPlanMap.values().forEach(planEntry -> stripNonLiveCaLinkedId(planEntry, liveIds));
        nonAparPlanMap.values().forEach(planEntry -> stripNonLiveCaLinkedId(planEntry, liveIds));
    }

    private Set<String> resolveLiveCaLinkedIds(Set<String> caIds) {
        Set<String> liveIds = new HashSet<>();
        for (String id : caIds) {
            try {
                Map<String, Object> meta = contentLookupService.getContentMetadata(id);
                if (MapUtils.isNotEmpty(meta) && Constants.LIVE.equalsIgnoreCase((String) meta.get(Constants.STATUS))) {
                    liveIds.add(id);
                } else {
                    log.debug("resolveLiveCaLinkedIds: Non-Live caLinkedId={}, status={}", id,
                            MapUtils.isNotEmpty(meta) ? meta.get(Constants.STATUS) : "not found");
                }
            } catch (Exception e) {
                log.warn("resolveLiveCaLinkedIds: Metadata read failed - caLinkedId={}", id, e);
            }
        }
        return liveIds;
    }

    private void stripNonLiveCaLinkedId(Map<String, Object> planEntry, Set<String> liveIds) {
        Object caId = planEntry.get(Constants.CA_LINKED_ID);
        if (!(caId instanceof String id) || StringUtils.isBlank(id)) {
            return;
        }
        if (!liveIds.contains(id)) {
            planEntry.remove(Constants.CA_LINKED_ID);
        }
    }

    /**
     * Resolves the user's access-controlled APAR plans for a given plan year without token validation.
     * Builds the user profile from userId directly, fetches active plans scoped to userOrgId
     * (and ministry/state if present on profile), applies the V4 userGroupId / V3 inline access control,
     * and returns only the APAR partition. Non-APAR plans are discarded. On profile load failure,
     * errorResponse is populated and an empty list is returned.
     *
     * @param userId        resolved user ID
     * @param userOrgId     user's root organisation ID
     * @param planYear      financial year in YYYY-YY form
     * @param errorResponse response object populated on profile load failure
     * @return list of access-controlled APAR plan entries; empty on failure or when none accessible
     */
    public List<Map<String, Object>> resolveAccessibleAparPlansByUserId(String userId, String userOrgId,
                                                                         String planYear, ApiResponse errorResponse) {
        Map<String, String> userProfile = buildUserProfile(userId, errorResponse);
        if (userProfile.isEmpty()) {
            return Collections.emptyList();
        }
        AtomicBoolean isCacheEnabled = new AtomicBoolean(false);
        CbPlanCacheVersions versions = versionMgr.getVersions(userOrgId,
                userProfile.get(Constants.MINISTRY_OR_STATE_ID_RQST), planYear);
        List<Map<String, Object>> activePlans = fetchPlansForUser(userProfile, userOrgId, planYear, isCacheEnabled, versions);
        if (CollectionUtils.isEmpty(activePlans)) {
            return Collections.emptyList();
        }
        Map<String, Map<String, Object>> aparPlanMap = new LinkedHashMap<>();
        Map<String, Map<String, Object>> nonAparPlanMap = new LinkedHashMap<>();
        buildPlanPartitions(activePlans, userProfile, aparPlanMap, nonAparPlanMap, new HashMap<>());
        return new ArrayList<>(aparPlanMap.values());
    }

    /**
     * Same as {@link #getCBPlanDictionaryForUser(ApiRequest, String)}, but access control is
     * evaluated against an overlaid profile: supplied {@code previousRootOrgId}/
     * {@code previousDesignation} replace (not OR with) the user's current rootorgid/designation;
     * every other field stays live. The plan fetch is scoped <b>strictly</b> to the evaluated org
     * only — plans targeted at that single org, fully hydrated via
     * {@code cbPlanCacheMgrV4.getCbPlanForOrgIdOnly} — deliberately excluding the platform-wide
     * ALL-scope plans, with no widening into the user's own org and no ministry-scoped plans. The response is
     * cached as a plain key/value in Redis (get-then-put, TTL only — no publish-version stamp,
     * unlike the standard dictionary's versioned cache), so a publish anywhere does not
     * invalidate this entry; it goes stale until the TTL expires. Known gaps, deliberately not
     * fixed here: no entitlement check that the supplied posting ever belonged to this user, and
     * the pre-existing N+1 in live-CA resolution gets worse here.
     *
     * @param request   API request optionally containing previousRootOrgId/previousDesignation and planYear
     * @param authToken authentication token
     * @return ApiResponse with aparPlanList and nonAparPlanList keyed by planYear
     */
    public ApiResponse getCBPlanDictionaryForPreviousPosting(ApiRequest request, String authToken) {
        log.debug("getCBPlanDictionaryForPreviousPosting: Entry");
        ApiResponse response = ProjectUtil.createDefaultResponse(Constants.API_CBPLAN_V4_GET_USER_DICTIONARY);
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (StringUtils.isBlank(userId)) {
                log.warn("getCBPlanDictionaryForPreviousPosting: Invalid or missing token");
                response.getParams().setErr(Constants.ERR_INVALID_OR_MISSING_AUTH_TOKEN);
                response.setResponseCode(HttpStatus.UNAUTHORIZED);
                return response;
            }
            Map<String, Object> requestData = extractRequestData(request);
            String requestedPlanYear = (String) requestData.get(Constants.REQUEST_PARAM_PLAN_YEAR);
            String planYear = resolvePlanYear(requestedPlanYear, response);
            if (Objects.isNull(planYear)) {
                return response;
            }
            Map<String, String> userProfile = buildUserProfile(userId, response);
            if (userProfile.isEmpty()) {
                return response;
            }
            Map<String, String> evaluationProfile = resolveEvaluationProfile(requestData, userProfile);
            String userOrgId = evaluationProfile.get(Constants.USER_ROOT_ORG_ID);
            log.info("getCBPlanDictionaryForPreviousPosting: Cache miss - userId={}, orgId={}, planYear={}",
                    userId, userOrgId, planYear);
            List<Map<String, Object>> activePlans = cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(userOrgId, planYear);
            if (CollectionUtils.isEmpty(activePlans)) {
                log.info("getCBPlanDictionaryForPreviousPosting: No active plans - userId={}, planYear={}", userId, planYear);
                if (StringUtils.isNotBlank(requestedPlanYear)) {
                    response.getResult().put(planYear, buildYearResult(new LinkedHashMap<>(), new LinkedHashMap<>()));
                    fetchAndAppendPreviousYearForPosting(response, evaluationProfile, requestData,
                            CbPlanYearUtil.resolvePreviousYear(planYear));
                    response.setParams(new ApiRespParam());
                    response.getParams().setStatus(Constants.SUCCESS);
                    response.setResponseCode(HttpStatus.OK);
                } else {
                    populateEmptyResponse(response, planYear);
                }
                return response;
            }
            Map<String, Map<String, Object>> aparPlanMap = new LinkedHashMap<>();
            Map<String, Map<String, Object>> nonAparPlanMap = new LinkedHashMap<>();
            partitionPostingPlans(activePlans, evaluationProfile, requestData, aparPlanMap, nonAparPlanMap);
            Set<String> orgIds = collectCreatedByOrgIds(aparPlanMap, nonAparPlanMap);
            Map<String, Map<String, String>> orgDetailsMap = fetchOrgDetails(orgIds);
            enrichOrgDetails(aparPlanMap, orgDetailsMap);
            enrichOrgDetails(nonAparPlanMap, orgDetailsMap);
            filterLiveContentInPlans(aparPlanMap, nonAparPlanMap);
            Map<String, Object> yearResult = buildYearResult(aparPlanMap, nonAparPlanMap);
            response.getResult().put(planYear, yearResult);
            if (StringUtils.isNotBlank(requestedPlanYear) && aparPlanMap.isEmpty() && nonAparPlanMap.isEmpty()) {
                log.info("getCBPlanDictionaryForPreviousPosting: Plans found but none accessible - userId={}, planYear={}, fetching previous year",
                        userId, planYear);
                fetchAndAppendPreviousYearForPosting(response, evaluationProfile, requestData,
                        CbPlanYearUtil.resolvePreviousYear(planYear));
            }
            response.setParams(new ApiRespParam());
            response.getParams().setStatus(Constants.SUCCESS);
            response.setResponseCode(HttpStatus.OK);
            log.info("getCBPlanDictionaryForPreviousPosting: Success - userId={}, planYear={}, aparCount={}, nonAparCount={}",
                    userId, planYear, aparPlanMap.size(), nonAparPlanMap.size());
        } catch (IllegalArgumentException e) {
            log.error("getCBPlanDictionaryForPreviousPosting: Invalid argument", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Invalid request parameters");
            response.setResponseCode(HttpStatus.BAD_REQUEST);
        } catch (Exception e) {
            log.error("getCBPlanDictionaryForPreviousPosting: Unexpected error", e);
            response.getParams().setStatus(Constants.FAILED);
            response.getParams().setErr("Failed to fetch CB Plan dictionary");
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    /**
     * Builds a minimal evaluation profile containing only the previous-posting fields
     * (rootOrgId and designation). No fields from the user's current profile are carried
     * over — criteria matching for previous posting evaluates strictly against these two
     * fields, so plans with department/group/other criteria will not match.
     * Returns {@code userProfile} itself, unmutated, when neither previous field is supplied.
     */
    private Map<String, String> resolveEvaluationProfile(Map<String, Object> requestData, Map<String, String> userProfile) {
        Object rawPreviousRootOrgId = requestData.get(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID);
        Object rawPreviousDesignation = requestData.get(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION);
        String previousRootOrgId = rawPreviousRootOrgId instanceof String str ? str.trim() : StringUtils.EMPTY;
        String previousDesignation = rawPreviousDesignation instanceof String str ? str.trim() : StringUtils.EMPTY;
        if (StringUtils.isBlank(previousRootOrgId) && StringUtils.isBlank(previousDesignation)) {
            return userProfile;
        }
        Map<String, String> evaluationProfile = new HashMap<>();
        evaluationProfile.put(Constants.USER_ROOT_ORG_ID,
                StringUtils.isNotBlank(previousRootOrgId) ? previousRootOrgId : userProfile.get(Constants.USER_ROOT_ORG_ID));
        if (StringUtils.isNotBlank(previousDesignation)) {
            evaluationProfile.put(Constants.DESIGNATION, previousDesignation);
        }
        log.info("resolveEvaluationProfile: userId={}, currentOrgId={}, evaluatedOrgId={}, designationOverlaid={}",
                userProfile.get(Constants.USER), userProfile.get(Constants.USER_ROOT_ORG_ID),
                evaluationProfile.get(Constants.USER_ROOT_ORG_ID), StringUtils.isNotBlank(previousDesignation));
        return evaluationProfile;
    }

    /**
     * Previous-posting sibling of {@link #fetchAndAppendPreviousYear}: fetches the previous
     * year's plans scoped strictly to the evaluated org, evaluates them against the overlaid
     * profile, and appends the result to the response. If no plans are found, an empty entry is
     * still added.
     */
    private void fetchAndAppendPreviousYearForPosting(ApiResponse response, Map<String, String> evaluationProfile,
                                                       Map<String, Object> requestData, String previousYear) {
        String evaluatedOrgId = evaluationProfile.get(Constants.USER_ROOT_ORG_ID);
        List<Map<String, Object>> prevPlans = cbPlanCacheMgrV4.getCbPlanForOrgIdOnly(evaluatedOrgId, previousYear);
        if (CollectionUtils.isEmpty(prevPlans)) {
            log.info("fetchAndAppendPreviousYearForPosting: No plans found - previousYear={}", previousYear);
            response.getResult().put(previousYear, buildYearResult(new LinkedHashMap<>(), new LinkedHashMap<>()));
            return;
        }
        Map<String, Map<String, Object>> aparPlanMap = new LinkedHashMap<>();
        Map<String, Map<String, Object>> nonAparPlanMap = new LinkedHashMap<>();
        partitionPostingPlans(prevPlans, evaluationProfile, requestData, aparPlanMap, nonAparPlanMap);
        Set<String> orgIds = collectCreatedByOrgIds(aparPlanMap, nonAparPlanMap);
        Map<String, Map<String, String>> orgDetailsMap = fetchOrgDetails(orgIds);
        enrichOrgDetails(aparPlanMap, orgDetailsMap);
        enrichOrgDetails(nonAparPlanMap, orgDetailsMap);
        filterLiveContentInPlans(aparPlanMap, nonAparPlanMap);
        response.getResult().put(previousYear, buildYearResult(aparPlanMap, nonAparPlanMap));
        log.info("fetchAndAppendPreviousYearForPosting: previousYear={}, aparCount={}, nonAparCount={}",
                previousYear, aparPlanMap.size(), nonAparPlanMap.size());
    }

    /**
     * Routes previous-posting plan partitioning to the correct evaluation strategy:
     * <ul>
     *   <li>any previous-posting field supplied (previousRootOrgId and/or previousDesignation)
     *       &rarr; exact-match V2: a plan is shown only when one of its user groups declares criteria
     *       whose keys equal the supplied evaluation-profile keys exactly and every value matches.
     *       So rootOrgId-only matches org-only plans, and rootOrgId+designation matches plans scoped
     *       to exactly that org and designation. Plans carrying extra or fewer criteria are excluded.</li>
     *   <li>neither supplied &rarr; standard V1 access control against the user's own profile.</li>
     * </ul>
     */
    private void partitionPostingPlans(List<Map<String, Object>> plans, Map<String, String> evaluationProfile,
                                       Map<String, Object> requestData,
                                       Map<String, Map<String, Object>> aparPlanMap,
                                       Map<String, Map<String, Object>> nonAparPlanMap) {
        if (isPreviousRootOrgIdSupplied(requestData) || isPreviousDesignationSupplied(requestData)) {
            log.debug("partitionPostingPlans: strategy=exactMatchV2, profileKeys={}, planCount={}",
                    evaluationProfile.keySet(), plans.size());
            buildPlanPartitionsV2(plans, evaluationProfile, aparPlanMap, nonAparPlanMap, new HashMap<>());
        } else {
            log.debug("partitionPostingPlans: strategy=accessControlV1, planCount={}", plans.size());
            buildPlanPartitions(plans, evaluationProfile, aparPlanMap, nonAparPlanMap, new HashMap<>());
        }
    }

    /**
     * @return {@code true} when the request carries a non-blank {@code previousDesignation} string.
     */
    private boolean isPreviousDesignationSupplied(Map<String, Object> requestData) {
        Object raw = requestData.get(Constants.REQUEST_PARAM_PREVIOUS_DESIGNATION);
        return raw instanceof String value && StringUtils.isNotBlank(value);
    }

    /**
     * @return {@code true} when the request carries a non-blank {@code previousRootOrgId} string.
     */
    private boolean isPreviousRootOrgIdSupplied(Map<String, Object> requestData) {
        Object raw = requestData.get(Constants.REQUEST_PARAM_PREVIOUS_ROOT_ORG_ID);
        return raw instanceof String value && StringUtils.isNotBlank(value);
    }

    /**
     * Exact-match sibling of {@link #buildPlanPartitions}. Reuses the same contextData parsing and
     * user-group batch fetch, then partitions via {@link #processPlansV2}.
     */
    private void buildPlanPartitionsV2(List<Map<String, Object>> plans,
                                       Map<String, String> userProfile,
                                       Map<String, Map<String, Object>> aparPlanMap,
                                       Map<String, Map<String, Object>> nonAparPlanMap,
                                       Map<String, Long> ugVersions) {
        Map<String, Map<String, Object>> parsedContextData = parseContextDataForPlans(plans);
        Map<String, Map<String, Object>> prefetchedUserGroups = batchFetchUserGroupsForPlans(plans, parsedContextData,
                ugVersions);
        processPlansV2(plans, userProfile, prefetchedUserGroups, parsedContextData, aparPlanMap, nonAparPlanMap);
    }

    /**
     * Exact-match sibling of {@code processPlans}: a plan is kept only when
     * {@link #evaluateAccessControlV2} confirms a user group whose criteria exactly match the profile.
     */
    private void processPlansV2(List<Map<String, Object>> plans,
                                Map<String, String> userProfile,
                                Map<String, Map<String, Object>> prefetchedUserGroups,
                                Map<String, Map<String, Object>> parsedContextData,
                                Map<String, Map<String, Object>> aparPlanMap,
                                Map<String, Map<String, Object>> nonAparPlanMap) {
        for (Map<String, Object> plan : plans) {
            try {
                if (!evaluateAccessControlV2(plan, userProfile, prefetchedUserGroups, parsedContextData)) {
                    continue;
                }
                String planId = (String) plan.get(Constants.PLAN_ID);
                boolean isApar = Boolean.TRUE.equals(plan.get(Constants.IS_APAR));
                Map<String, Object> planEntry = buildPlanEntry(plan);
                if (isApar) {
                    aparPlanMap.put(planId, planEntry);
                } else {
                    nonAparPlanMap.put(planId, planEntry);
                }
            } catch (Exception e) {
                log.error("processPlansV2: Failed to process plan={}", plan.get(Constants.PLAN_ID), e);
            }
        }
    }

    /**
     * Exact-match access control: a plan is accessible only when one of its user groups declares
     * criteria whose key set equals the evaluation-profile key set (currently rootOrgId + designation)
     * and every criterion value matches the profile. Plans with no contextData, empty contextData, or
     * no user groups are never accessible under this strategy.
     */
    private boolean evaluateAccessControlV2(Map<String, Object> plan,
                                            Map<String, String> userProfile,
                                            Map<String, Map<String, Object>> prefetchedUserGroups,
                                            Map<String, Map<String, Object>> parsedContextData) {
        String planId = (String) plan.get(Constants.PLAN_ID);
        Map<String, Object> contextData = parsedContextData.get(planId);
        if (MapUtils.isEmpty(contextData)) {
            return false;
        }
        Object accessControlObj = contextData.get(Constants.ACCESS_CONTROL);
        if (!(accessControlObj instanceof Map<?, ?>)) {
            return false;
        }
        Object userGroupsObj = ((Map<?, ?>) accessControlObj).get(Constants.USER_GROUPS);
        if (!(userGroupsObj instanceof List<?> rawList) || rawList.isEmpty()) {
            return false;
        }
        List<Map<String, Object>> userGroups = castToMapList(rawList);
        Set<String> requiredKeys = requiredProfileCriteriaKeys(userProfile);
        boolean hasV4Format = userGroups.stream().anyMatch(g -> g.containsKey(Constants.USER_GROUP_ID));
        if (hasV4Format) {
            return evaluateV4UserGroupsV2(userGroups, userProfile, prefetchedUserGroups, requiredKeys);
        }
        return evaluateV3InlineCriteriaV2(userGroups, userProfile, requiredKeys);
    }

    /**
     * V4 exact match: returns {@code true} as soon as a referenced user group's resolved criteria
     * keys equal {@code requiredKeys} AND all its criterion values match the profile. Blank group
     * ids and groups missing from the prefetch are skipped; the key-set check short-circuits the
     * value check so groups that constrain the wrong fields never reach {@code matchesUserGroupCriteria}.
     */
    private boolean evaluateV4UserGroupsV2(List<Map<String, Object>> userGroups,
                                           Map<String, String> userProfile,
                                           Map<String, Map<String, Object>> prefetchedUserGroups,
                                           Set<String> requiredKeys) {
        for (Map<String, Object> userGroup : userGroups) {
            String userGroupId = (String) userGroup.get(Constants.USER_GROUP_ID);
            Map<String, Object> groupEntity = StringUtils.isNotBlank(userGroupId)
                    ? prefetchedUserGroups.get(userGroupId)
                    : null;
            if (MapUtils.isNotEmpty(groupEntity)
                    && collectV4CriteriaKeys(groupEntity).equals(requiredKeys)
                    && matchesUserGroupCriteria(groupEntity, userProfile)) {
                return true;
            }
        }
        return false;
    }

    /**
     * V3 exact match: returns {@code true} as soon as an inline user group's criteria keys equal
     * {@code requiredKeys} AND all its criterion values match the profile. The key-set check
     * short-circuits the value check, so a group constraining only one of the required fields is
     * rejected without evaluating {@code matchesV3UserGroup}.
     */
    private boolean evaluateV3InlineCriteriaV2(List<Map<String, Object>> userGroups,
                                               Map<String, String> userProfile,
                                               Set<String> requiredKeys) {
        for (Map<String, Object> userGroup : userGroups) {
            if (collectV3CriteriaKeys(userGroup).equals(requiredKeys)
                    && matchesV3UserGroup(userGroup, userProfile)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Collects the distinct (already lowercase-normalized) criterion keys declared by a V4 user
     * group entity's {@code criteria} column. Returns an empty set when the column is absent or malformed.
     */
    private Set<String> collectV4CriteriaKeys(Map<String, Object> groupEntity) {
        Set<String> keys = new HashSet<>();
        Object criteriaObj = groupEntity.get(Constants.COL_CRITERIA);
        if (criteriaObj instanceof List<?> criteriaList) {
            for (Object item : criteriaList) {
                if (item instanceof Map<?, ?> criteriaMap) {
                    for (Object key : criteriaMap.keySet()) {
                        keys.add(String.valueOf(key));
                    }
                }
            }
        }
        return keys;
    }

    /**
     * Collects the distinct (already lowercase-normalized) {@code criteriaKey} values from a V3
     * inline user group's {@code userGroupCriteriaList}. Returns an empty set when the list is
     * absent or malformed.
     */
    private Set<String> collectV3CriteriaKeys(Map<String, Object> userGroup) {
        Set<String> keys = new HashSet<>();
        Object listObj = userGroup.get(Constants.USER_GROUP_CRITERIA_LIST);
        if (listObj instanceof List<?> criteriaList) {
            for (Object item : criteriaList) {
                if (item instanceof Map<?, ?> criteria
                        && criteria.get(Constants.CRITERIA_KEY) instanceof String key) {
                    keys.add(key);
                }
            }
        }
        return keys;
    }

    /**
     * Derives the set of criterion keys a plan's user group must declare to be an exact match:
     * every evaluation-profile key except the internal {@code user} id key. Under the current
     * previous-posting scope this resolves to {@code rootorgid} + {@code designation}.
     */
    private Set<String> requiredProfileCriteriaKeys(Map<String, String> userProfile) {
        Set<String> keys = new HashSet<>(userProfile.keySet());
        keys.remove(Constants.USER);
        return keys;
    }

}
