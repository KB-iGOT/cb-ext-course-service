package com.igot.cb.service;

import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.cache.RedisCacheMgr;
import com.igot.cb.cassandra.CassandraOperation;
import org.apache.commons.collections4.MapUtils;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

import com.igot.cb.cache.AccessSettingRuleCacheMgr;
import com.igot.cb.cbplan.dto.CbPlanContentOccurrence;
import com.igot.cb.cbplan.service.CbPlanServiceV3;
import com.igot.cb.model.ApiRequest;
import com.igot.cb.model.ApiResponse;
import com.igot.cb.model.CachedAccessSettingRule;
import com.igot.cb.util.AccessTokenValidator;
import com.igot.cb.util.Constants;

import lombok.extern.slf4j.Slf4j;

import static com.igot.cb.util.Constants.*;

/**
 * Service implementation for managing course access based on user profiles and access setting rules.
 */
@Service
@Slf4j
public class CourseAccessServiceImpl {
    private static final String REQUEST_BODY_NULL_OR_EMPTY = "Request body is null or empty";
    private static final String API_COURSE_ACCESS_GET_COURSES_FOR_USER = "api.courseAccess.getCoursesForUser";
    private static final String IDENTIFIERS_KEY = "identifiers";
    private static final String COUNT_KEY = "count";

    private final AccessTokenValidator accessTokenValidator;
    private final UserAndOrgServiceImpl userProfileServiceImpl;
    private final AccessSettingRuleCacheMgr accessSettingRuleCacheMgr;
    private final ContentInfoServiceImpl contentService;
    private final OutboundRequestHandlerServiceImpl outboundRequestHandlerService;
    private final ObjectMapper objectMapper;
    private final CbPlanLearnerServiceImpl cbPlanLearnerService;
    private final RedisCacheMgr redisCacheMgr;
    private final CbPlanServiceV3 cbPlanServiceV3;
    private final CassandraOperation cassandraOperation;


    @Value("${content.read.fields}")
    private String contentReadFields;

    @Value("${sb.search.service.host}")
    private String sbSearchServiceHost;

    @Value("${sb.composite.v4.search}")
    private String sbCompositeV4Search;

    @Value("${cb.search.limit:100}")
    private int searchLimit;

    @Value("${cb.search.offset:0}")
    private int searchOffset;

    @Value("${cb.search.access.settings.enabled:true}")
    private boolean accessSettingsEnabled;

    @Value("${cb.cache.course.ttl:600000}")
    private long cacheTtlMs;

    @Value("${cios.integration.search.host}")
    private String ciosSearchServiceHost;

    @Value("${cios.integration.search}")
    private String ciosSearch;

    @Value("${cios.search.limit:100}")
    private int ciosSearchLimit;

    @Value("${cios.search.offset:0}")
    private int ciosSearchOffset;

    @Value("${access.course.cache.ttl.seconds:600}")
    private Integer accessCacheTtlSecods;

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

    private final Map<String, List<String>> courseCategoryCache = new ConcurrentHashMap<>();
    private final Map<String, Long> cacheTimestamps = new ConcurrentHashMap<>();

    private final ObjectMapper mapper = new ObjectMapper();

    /**
     * Constructor for CourseAccessServiceImpl.
     *
     * @param accessTokenValidator Validator for access tokens.
     * @param userProfileServiceImpl Service to fetch user profiles.
     * @param accessSettingRuleCacheMgr Cache manager for access setting rules.
     */
    public CourseAccessServiceImpl(AccessTokenValidator accessTokenValidator,
                                   UserAndOrgServiceImpl userProfileServiceImpl, AccessSettingRuleCacheMgr accessSettingRuleCacheMgr, ContentInfoServiceImpl contentService, OutboundRequestHandlerServiceImpl outboundRequestHandlerService1, CbPlanLearnerServiceImpl cbPlanLearnerService, RedisCacheMgr redisCacheMgr, CassandraOperation cassandraOperation, CbPlanServiceV3 cbPlanServiceV3) {
        this.accessTokenValidator = accessTokenValidator;
        this.userProfileServiceImpl = userProfileServiceImpl;
        this.accessSettingRuleCacheMgr = accessSettingRuleCacheMgr;
        this.contentService = contentService;
        this.outboundRequestHandlerService = outboundRequestHandlerService1;
        this.objectMapper = new ObjectMapper();
        this.cbPlanLearnerService = cbPlanLearnerService;
        this.redisCacheMgr = redisCacheMgr;
        this.cassandraOperation = cassandraOperation;
        this.cbPlanServiceV3 = cbPlanServiceV3;
    }

    /**
     * Retrieves courses accessible to a user based on their profile and access setting rules.
     *
     * @param request   The request containing user details.
     * @param authToken The authentication token for the user.
     * @return ApiResponse containing the list of accessible courses or error details.
     */
    public ApiResponse getCoursesForUser(Map<String, Object> request, String authToken) {
        log.info("CourseAccessServiceImpl::getCoursesForUser:inside");
        ApiResponse response = ApiResponse.createDefaultResponse("api/courseAccess/getCoursesForUser");

        String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
        if (!StringUtils.hasText(userId)) {
            String errMsg = "Invalid or missing authentication token";
            log.error(errMsg);
            response.updateErrorDetails(errMsg, HttpStatus.UNAUTHORIZED);
            return response;
        }

        // Validate the request payload
        if (MapUtils.isEmpty(request)) {
            String errMsg = REQUEST_BODY_NULL_OR_EMPTY;
            log.error(errMsg);
            response.updateErrorDetails(errMsg, HttpStatus.BAD_REQUEST);
            return response;
        }

        ApiResponse cachedResponse = tryGetCoursesForUserFromCache(userId, response);
        if (cachedResponse != null) {
            return cachedResponse;
        }

        // Fetch user profile details
        Map<String, Integer> userProfile = userProfileServiceImpl.getUserProfile(userId);
        populateUserCoursesIntoResponse(userId, userProfile, response);
        // If user has access to the course then return that list.
        return response;
    }

    private ApiResponse tryGetCoursesForUserFromCache(String userId, ApiResponse response) {
        String cachedCourseForUser = redisCacheMgr.getFromCache(Constants.ACCESS_KEY + userId);
        if (cachedCourseForUser == null || cachedCourseForUser.isEmpty()) {
            return null;
        }
        if (cachedCourseForUser.equalsIgnoreCase(Constants.NO_RECORDS_FOUND)) {
            response.getResult().put(Constants.CONTENT, new ArrayList<>());
            return response;
        }
        try {
            response.getResult().put(Constants.CONTENT, mapper.readValue(
                    cachedCourseForUser,
                    new TypeReference<List<Map<String, Object>>>() {}
            ));
            log.info("AccessSettingRule evalution: UserId: ", userId);
            return response;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private void populateUserCoursesIntoResponse(String userId, Map<String, Integer> userProfile, ApiResponse response) {
        try {
            List<Map<String, Object>> userCourses = new ArrayList<>();
            if (retrieveUserCourses(userProfile, userCourses)) {
                log.info("AccessSettingRule evalution: UserId: {} courses retrieved: {}", userId, userCourses.size());
                if (!userCourses.isEmpty()) {
                    log.info("No courses found for user profile: {}", userProfile);
                    cacheUserCoursesAsJson(userId, userCourses);
                }else {
                    redisCacheMgr.putInCache(Constants.ACCESS_KEY+userId, Constants.NO_RECORDS_FOUND);
                }
                response.getResult().put(Constants.CONTENT, userCourses);
            } else {
                response.getResult().put(Constants.CONTENT, new ArrayList<>());
            }
        } catch (Exception e) {
            log.error("Error occurred while migrating access setting rules: {}", e.getMessage(), e);
            response.updateErrorDetails("Rule evalution failed due to an error", HttpStatus.INTERNAL_SERVER_ERROR);
        }
    }

    private void cacheUserCoursesAsJson(String userId, List<Map<String, Object>> userCourses) {
        try {
            redisCacheMgr.putInCache(Constants.ACCESS_KEY+userId, mapper.writeValueAsString(userCourses));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private boolean retrieveUserCourses(Map<String, Integer> userProfile, List<Map<String, Object>> userCourses) {
        Collection<CachedAccessSettingRule> cachedAccessSettingRules = accessSettingRuleCacheMgr
                .getAccessSettingRules();
        if (cachedAccessSettingRules.isEmpty()) {
            log.error("No access setting rules found in cache");
            return false;
        }

        for (CachedAccessSettingRule rule : cachedAccessSettingRules) {
            Map<String, Object> accessSettingIdMap = (Map<String, Object>) rule.getContextData()
                    .get(Constants.ACCESS_CONTROL_ID);
            if (evaluateAccessSettingRule(accessSettingIdMap, userProfile)) {
                List<String> fieldsToFetch = Arrays.asList(contentReadFields.split(","));
                Map<String, Object> contentDetails = contentService.readContent(rule.getContextId(), fieldsToFetch);
                userCourses.add(contentDetails);
            }
        }
        return true;
    }

    private boolean evaluateAccessSettingRule(Map<String, Object> accessSettingIdMap,
            Map<String, Integer> userProfile) {
        return evaluateAccessSettingRuleShared(accessSettingIdMap, userProfile, false, log);
    }

    /**
     * Shared with PromotionalContentServiceImpl, whose rule-matching logic is identical
     * except for whether an empty criteria list grants or denies access for that userGroup.
     */
    @SuppressWarnings("unchecked")
    static boolean evaluateAccessSettingRuleShared(Map<String, Object> accessSettingIdMap,
                                                    Map<String, Integer> userProfile,
                                                    boolean grantAccessWhenCriteriaListEmpty,
                                                    org.slf4j.Logger log) {
        if (MapUtils.isEmpty(accessSettingIdMap) || MapUtils.isEmpty(userProfile)) {
            log.error("Access setting ID map or user profile is empty");
            return false;
        }
        List<Map<String, Object>> userGroups = (List<Map<String, Object>>) accessSettingIdMap
                .get(Constants.USER_GROUPS);
        if (CollectionUtils.isEmpty(userGroups)) {
            return false;
        }

        for (Map<String, Object> userGroup : userGroups) {
            List<Map<String, Object>> criteriaList = (List<Map<String, Object>>) userGroup
                    .get(Constants.USER_GROUP_CRITERIA_LIST);
            if (CollectionUtils.isEmpty(criteriaList)) {
                if (grantAccessWhenCriteriaListEmpty) {
                    return true;
                }
                break;
            }
            if (userGroupMatchesAllCriteria(userGroup, criteriaList, userProfile, log)) {
                return true;
            }
        }
        return false;
    }

    private static boolean userGroupMatchesAllCriteria(Map<String, Object> userGroup,
                                                         List<Map<String, Object>> criteriaList,
                                                         Map<String, Integer> userProfile,
                                                         org.slf4j.Logger log) {
        String userGroupId = (String) userGroup.get(Constants.USER_GROUP_ID);
        boolean isUserHasAccess = false;
        for (Map<String, Object> criteria : criteriaList) {
            String criteriaKey = criteria.get(Constants.CRITERIA_KEY).toString().toLowerCase();
            BitSet criteriaValue = (BitSet) criteria.get(Constants.CRITERIA_VALUE);
            Integer userCriteriaValue = userProfile.get(criteriaKey);
            if (userCriteriaValue == null || !criteriaValue.get(userCriteriaValue)) {
                log.info("User profile does not contain criteria key: {} in userGroup: {}", criteriaKey,
                        userGroupId);
                isUserHasAccess = false;
                break;
            } else {
                isUserHasAccess = true;
            }
        }
        if (isUserHasAccess) {
            log.info("User profile does matches all criteria in userGroup: {}", userGroupId);
        }
        return isUserHasAccess;
    }

    public ApiResponse getAssignedCoursesForUser(Map<String, Object> request, String authToken) {
        log.info("CourseAccessServiceImpl::getAssignedCoursesForUser:inside");
        ApiResponse response = ApiResponse.createDefaultResponse(API_COURSE_ACCESS_GET_COURSES_FOR_USER);
        String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
        if (userId == null) {
            return response;
        }
        return getAssignedCoursesForUserByAdmin(userId, request, authToken);
    }

    public ApiResponse getAssignedCoursesForUserByAdmin(String userId, Map<String, Object> request, String authToken) {
        log.info("CourseAccessServiceImpl::getAssignedCoursesForUserByAdmin:inside");
        ApiResponse response = ApiResponse.createDefaultResponse(API_COURSE_ACCESS_GET_COURSES_FOR_USER);
        try {
            // Validate the request payload
            if (MapUtils.isEmpty(request)) {
                String errMsg = REQUEST_BODY_NULL_OR_EMPTY;
                log.error(errMsg);
                response.updateErrorDetails(errMsg, HttpStatus.BAD_REQUEST);
                return response;
            }
            String courseCategory = (String) request.get(Constants.COURSE_CATEGORY);
            if (!StringUtils.hasText(courseCategory)) {
                response.updateErrorDetails("Missing course category in request", HttpStatus.BAD_REQUEST);
                return response;
            }
            String redisKey = Constants.ACCESS_KEY + "_" + courseCategory + "_" + userId;
            List<Map<String, Object>> cacheResult = fetchFromRedisCache(redisKey);

            if (!CollectionUtils.isEmpty(cacheResult)) {
                response.getResult().put(Constants.CONTENT, cacheResult);
                return response;
            }
            List<String> courseIds = getCoursesFromCacheOrService(courseCategory);
            if (CollectionUtils.isEmpty(courseIds)) {
                log.warn("No course identifiers found for category: {}", courseCategory);
                response.getResult().put(Constants.CONTENT, new ArrayList<>());
                return response;
            }
            // Fetch user profile details
            Map<String, Integer> userProfile = userProfileServiceImpl.getUserProfile(userId);
            List<CachedAccessSettingRule> rules = loadAccessSettingRules(courseIds, courseCategory);
            List<Map<String, Object>> userCourses = new ArrayList<>();
            if (rules.isEmpty()) {
                log.warn("No access setting rules found for course category: {}", courseCategory);
                response.getResult().put(Constants.CONTENT, userCourses);
                return response;
            }
            for (CachedAccessSettingRule rule : rules) {
                addUserCourseIfAccessible(rule, userProfile, userCourses);
            }
            log.info("AccessSettingRule evaluation: UserId: {} | Courses retrieved: {}", userId, userCourses.size());
            redisCacheMgr.putInCache(redisKey, mapper.writeValueAsString(userCourses));
            response.getResult().put(Constants.CONTENT, userCourses);
        } catch (Exception e) {
            log.error("Error occurred while evaluating access setting rules: {}", e.getMessage(), e);
            response.updateErrorDetails("Rule evaluation failed due to an error", HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    private List<CachedAccessSettingRule> loadAccessSettingRules(List<String> courseIds, String courseCategory) {
        List<CachedAccessSettingRule> rules = new ArrayList<>();
        for (String courseId : courseIds) {
            CachedAccessSettingRule rule = accessSettingRuleCacheMgr.getOrLoadAccessSettingRule(courseId, courseCategory);
            if (rule != null) {
                rules.add(rule);
            }
        }
        return rules;
    }

    @SuppressWarnings("unchecked")
    private void addUserCourseIfAccessible(CachedAccessSettingRule rule, Map<String, Integer> userProfile,
            List<Map<String, Object>> userCourses) {
        Map<String, Object> contextData = rule.getContextData();
        if (contextData == null || !contextData.containsKey(Constants.ACCESS_CONTROL_ID)) {
            log.warn("No accessControl found in rule: {}", rule.getCacheKey());
            return;
        }
        Map<String, Object> accessSettingIdMap =
                (Map<String, Object>) contextData.get(Constants.ACCESS_CONTROL_ID);

        if (evaluateAccessSettingRule(accessSettingIdMap, userProfile)) {
            List<String> fieldsToFetch = Arrays.asList(contentReadFields.split(","));
            Map<String, Object> contentDetails =
                    contentService.readContent(rule.getContextId(), fieldsToFetch);
            // --- Begin custom logic for courseUnits ---
            if (contentDetails != null &&
                    Constants.COURSE_CATEGORY_COMPREHENSIVE_ASSESSMENT_PROGRAM.equals(contentDetails.get(Constants.COURSE_CATEGORY)) &&
                    contentDetails.get(Constants.CHILD_NODES) instanceof List &&
                    contentDetails.get(Constants.LEAF_NODES) instanceof List) {
                List<String> childNodes = (List<String>) contentDetails.get(Constants.CHILD_NODES);
                List<String> leafNodes = (List<String>) contentDetails.get(Constants.LEAF_NODES);
                Set<String> leafSet = new HashSet<>(leafNodes);
                List<String> courseUnits = childNodes.stream()
                        .filter(child -> !leafSet.contains(child))
                        .toList();
                contentDetails.put(Constants.COURSE_UNITS, courseUnits);
                contentDetails.put(Constants.END_DATE_CAMEL, contentDetails.get(Constants.END_DATE_CAMEL));
            }
            // --- End custom logic for courseUnits ---
            userCourses.add(contentDetails);
        }
    }

    public Map<String, Object> fetchAccessSettingsEnabledCoursesForCategory(String courseCategory) {
        HashMap<String, Object> reqBody = new HashMap<>();
        HashMap<String, Object> req = new HashMap<>();
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.COURSE_CATEGORY, courseCategory);
        filters.put(Constants.ACCESS_SETTINGS_ENABLED, accessSettingsEnabled);
        filters.put(Constants.STATUS, Arrays.asList(Constants.LIVE));
        req.put(Constants.FILTERS, filters);
        req.put(Constants.LIMIT, searchLimit);
        req.put(Constants.OFFSET, searchOffset);
        req.put(Constants.FIELDS, Collections.singletonList(Constants.IDENTIFIER));
        reqBody.put(Constants.REQUEST, req);
        Map<String, Object> compositeSearchRes = outboundRequestHandlerService.fetchResultUsingPost(
                sbSearchServiceHost + sbCompositeV4Search, reqBody, null);
        if (MapUtils.isEmpty(compositeSearchRes)) {
            return compositeSearchRes;
        }
        Map<String, Object> result = (Map<String, Object>) compositeSearchRes.get(Constants.RESULT);
        if (result == null || !result.containsKey(Constants.COUNT)) {
            return compositeSearchRes;
        }
        int totalCount = ((Number) result.get(Constants.COUNT)).intValue();
        if (totalCount <= searchLimit) {
            return compositeSearchRes;
        }
        log.info("Total count {} exceeds search limit {}. Fetching remaining pages...", totalCount, searchLimit);
        List<Map<String, Object>> allContent = new ArrayList<>(totalCount);
        List<Map<String, Object>> initialContent = (List<Map<String, Object>>) result.get(Constants.CONTENT);
        if (initialContent != null) {
            allContent.addAll(initialContent);
        }
        fetchRemainingPages(reqBody, req, totalCount, allContent);
        result.put(Constants.CONTENT, allContent);
        log.info("Successfully fetched all {} items across multiple pages", allContent.size());
        return compositeSearchRes;
    }

    @SuppressWarnings("unchecked")
    private void fetchRemainingPages(Map<String, Object> reqBody, Map<String, Object> req, int totalCount,
            List<Map<String, Object>> allContent) {
        int currentOffset = searchLimit;
        while (currentOffset < totalCount) {
            req.put(Constants.OFFSET, currentOffset);
            Map<String, Object> nextPageRes = outboundRequestHandlerService.fetchResultUsingPost(
                    sbSearchServiceHost + sbCompositeV4Search, reqBody, null);

            if (MapUtils.isNotEmpty(nextPageRes)) {
                Map<String, Object> nextResult = (Map<String, Object>) nextPageRes.get(Constants.RESULT);
                if (nextResult != null) {
                    List<Map<String, Object>> nextContent = (List<Map<String, Object>>) nextResult.get(Constants.CONTENT);
                    if (nextContent != null && !nextContent.isEmpty()) {
                        allContent.addAll(nextContent);
                    } else {
                        break;
                    }
                }
            }
            currentOffset += searchLimit;
        }
    }

    private List<String> getCoursesFromCacheOrService(String courseCategory) {
        try {
            String redisKey = "access_settings_enabled_" + courseCategory;
            String cachedData = redisCacheMgr.getFromCache(redisKey);
            if (StringUtils.hasText(cachedData)) {
                List<String> cachedCourses = readCachedCourseList(cachedData, courseCategory);
                if (cachedCourses != null) {
                    log.info("Redis cache hit for category: {}", courseCategory);
                    return cachedCourses;
                }
            }

            log.info("Cache miss or expired for category: {}, fetching from service", courseCategory);
            Map<String, Object> fetchedCourses = fetchAccessSettingsEnabledCoursesForCategory(courseCategory);

            if (MapUtils.isNotEmpty(fetchedCourses)) {
                List<String> identifiers = extractIdentifiers(fetchedCourses, courseCategory);
                if (!identifiers.isEmpty()) {
                    redisCacheMgr.putInCache(redisKey, mapper.writeValueAsString(identifiers), accessCacheTtlSecods);
                    log.info("Cached {} course identifiers for category {} in Redis", identifiers.size(), courseCategory);
                    return identifiers;
                } else {
                    log.warn("No course identifiers found for category {}", courseCategory);
                }
            }

        } catch (Exception e) {
            log.error("Error while fetching or caching courses for category {}: {}", courseCategory, e.getMessage(), e);
            return Collections.emptyList();
        }
        return Collections.emptyList();
    }

    private List<String> readCachedCourseList(String cachedData, String courseCategory) {
        try {
            return mapper.readValue(cachedData, new TypeReference<List<String>>() {});
        } catch (Exception e) {
            log.error("Failed to parse cached course list from Redis for category {}: {}", courseCategory, e.getMessage(), e);
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private List<String> extractIdentifiers(Map<String, Object> fetchedCourses, String courseCategory) {
        List<String> identifiers = new ArrayList<>();
        try {
            Map<String, Object> result = (Map<String, Object>) fetchedCourses.get(Constants.RESULT);
            if (result != null && result.containsKey(Constants.CONTENT)) {
                List<Map<String, Object>> contentList = (List<Map<String, Object>>) result.get(Constants.CONTENT);
                if (contentList != null) {
                    identifiers = contentList.stream()
                            .map(item -> (String) item.get(Constants.IDENTIFIER))
                            .filter(Objects::nonNull)
                            .toList();
                }
            }
        } catch (Exception e) {
            log.error("Error extracting identifiers for category {}: {}", courseCategory, e.getMessage(), e);
        }
        return identifiers;
    }

    private List<Map<String, Object>> fetchFromRedisCache(String redisKey) {
        log.info("Fetching data from Redis cache for key: {}", redisKey);
        String cachedData = redisCacheMgr.getFromCache(redisKey);
        if (!StringUtils.hasText(cachedData)) {
            return Collections.emptyList();
        }
        try {
            return mapper.readValue(
                    cachedData,
                    new TypeReference<List<Map<String, Object>>>() {}
            );
        } catch (JsonProcessingException e) {
            log.error("Failed parsing cached redis data for key {}: {}", redisKey, e.getMessage());
            return Collections.emptyList();
        }
    }

    public ApiResponse getAssignedExternalCoursesForUser(Map<String,Object> request,String authToken) {
        log.info("CourseAccessServiceImpl::getAssignedCoursesForUser:inside");
        ApiResponse response = ApiResponse.createDefaultResponse(API_COURSE_ACCESS_GET_COURSES_FOR_USER);
        try {
            String userId = accessTokenValidator.fetchUserIdFromAccessToken(authToken, response);
            if (!StringUtils.hasText(userId)) {
                return response;
            }
            if (MapUtils.isEmpty(request)) {
                String errMsg = REQUEST_BODY_NULL_OR_EMPTY;
                log.error(errMsg);
                response.updateErrorDetails(errMsg, HttpStatus.BAD_REQUEST);
                return response;
            }
            String partnerId = (String) request.get(Constants.PARTNER_ID);
            if (!StringUtils.hasText(partnerId)) {
                response.updateErrorDetails("Missing partnerId in request", HttpStatus.BAD_REQUEST);
                return response;
            }
            String redisKey = Constants.ACCESS_KEY + partnerId + "_" + userId;
            List<Map<String, Object>> cacheResult = fetchFromRedisCache(redisKey);

            if (org.apache.commons.collections4.CollectionUtils.isNotEmpty(cacheResult)) {
                response.getResult().put(Constants.CONTENT, cacheResult);
                return response;
            }
            List<String> courseIds = getCoursesFromCacheOrServiceForExternalCourse(partnerId);
            if (CollectionUtils.isEmpty(courseIds)) {
                log.warn("No course identifiers found for externalCourses");
                response.getResult().put(Constants.CONTENT, new ArrayList<>());
                return response;
            }

            Map<String, Integer> userProfile = userProfileServiceImpl.getUserProfile(userId);
            List<CachedAccessSettingRule> rules = loadAccessSettingRules(courseIds, Constants.EXTERNAL_COURSES);
            List<Map<String, Object>> userCourses = new ArrayList<>();
            if (rules.isEmpty()) {
                log.warn("No access setting rules found for External Courses");
                response.getResult().put(Constants.CONTENT, userCourses);
                return response;
            }
            for (CachedAccessSettingRule rule : rules) {
                addExternalUserCourseIfAccessible(rule, userProfile, userCourses);
            }
            log.info("AccessSettingRule evaluation: UserId: {} | Courses retrieved: {}", userId, userCourses.size());
            redisCacheMgr.putInCache(Constants.ACCESS_KEY+partnerId+Constants.UNDERSCORE+userId, mapper.writeValueAsString(userCourses));
            response.getResult().put(Constants.CONTENT, userCourses);
        } catch (Exception e) {
            log.error("Error occurred while evaluating access setting rules: {}", e.getMessage(), e);
            response.updateErrorDetails("Rule evaluation failed due to an error", HttpStatus.INTERNAL_SERVER_ERROR);
        }
        return response;
    }

    @SuppressWarnings("unchecked")
    private void addExternalUserCourseIfAccessible(CachedAccessSettingRule rule, Map<String, Integer> userProfile,
            List<Map<String, Object>> userCourses) {
        Map<String, Object> contextData = rule.getContextData();
        if (MapUtils.isNotEmpty(contextData) || contextData.containsKey(Constants.ACCESS_CONTROL_ID)) {
            Map<String, Object> accessSettingIdMap =
                    (Map<String, Object>) contextData.get(Constants.ACCESS_CONTROL_ID);

            if (evaluateAccessSettingRule(accessSettingIdMap, userProfile)) {
                List<String> fieldsToFetch = new ArrayList<>();
                Map<String, Object> contentDetails =
                        contentService.readContent(rule.getContextId(), fieldsToFetch);
                Object contentObj = contentDetails.get("content");
                Map<String, Object> externalCourse = mapper.convertValue(
                        contentObj,
                        new TypeReference<Map<String, Object>>() {
                        }
                );
                userCourses.add(externalCourse);
            }
        }
    }

    private List<String> getCoursesFromCacheOrServiceForExternalCourse(String partnerId) {
        try {
            String cacheKey = "access_settings_enabled_" + partnerId;
            List<String> cachedCourses = courseCategoryCache.get(cacheKey);
            Long lastUpdated = cacheTimestamps.get(cacheKey);
            boolean isCacheValid = lastUpdated != null &&
                    (System.currentTimeMillis() - lastUpdated) < cacheTtlMs;

            if (isCacheValid && org.apache.commons.collections4.CollectionUtils.isNotEmpty(cachedCourses)) {
                log.info("Cache hit for category: {}", partnerId);
                return cachedCourses;
            }

            log.info("Cache miss or expired for category: {}, fetching from service", partnerId);
            List<String> fetchedCourses = fetchAccessSettingsEnabledCoursesForExternalCourses(partnerId);
            if (!fetchedCourses.isEmpty()) {
                courseCategoryCache.put(cacheKey, fetchedCourses);
                cacheTimestamps.put(cacheKey, System.currentTimeMillis());
                log.info("Cached {} course identifiers for partnerId {}", fetchedCourses.size(), partnerId);
                return fetchedCourses;
            } else {
                log.warn("No course identifiers found for category {}", partnerId);
            }
        } catch (Exception e) {
            log.error("Error while fetching or caching courses for category {}: {}", partnerId, e.getMessage(), e);
            return Collections.emptyList();
        }
        return Collections.emptyList();
    }

    public List<String> fetchAccessSettingsEnabledCoursesForExternalCourses(String partnerId) {
        HashMap<String, Object> req = new HashMap<>();
        Map<String, Object> filters = new HashMap<>();
        filters.put(Constants.ACCESS_SETTINGS_ENABLED, accessSettingsEnabled);
        filters.put(Constants.STATUS, Constants.LIVE_KEY);
        filters.put(Constants.PARTNER_ID, partnerId);
        req.put(Constants.FILTER_CRITERIA_MAP, filters);
        req.put(Constants.PAGE_SIZE, ciosSearchLimit);
        req.put(Constants.PAGE_NUMBER, ciosSearchOffset);
        List<String> fields = Collections.singletonList(Constants.CONTENT_ID);
        req.put(Constants.REQUESTED_FIELDS, fields);

        Map<String, Object> ciosSearchRes = outboundRequestHandlerService.fetchResultUsingPost(
                ciosSearchServiceHost + ciosSearch, req,
                null);
        JsonNode ciosContentNode = mapper.convertValue(ciosSearchRes, JsonNode.class);
        JsonNode dataArray = ciosContentNode.path(Constants.DATA);
        List<String> contentIds = new ArrayList<>();

        if (dataArray.isArray()) {
            for (JsonNode node : dataArray) {
                if (node.has(Constants.CONTENT_ID)) {
                    contentIds.add(node.get(Constants.CONTENT_ID).asText());
                }
            }
        }
        return contentIds;
    }

    public ApiResponse getPersonalContentInfo(String authToken) {
        ApiResponse response = ApiResponse.createDefaultResponse(Constants.API_PERSONAL_CONTENT_INFO);
        try {
            Map<String, Object> tokenData = accessTokenValidator.fetchUserIdAndOrg(authToken);
            String userId = (String) tokenData.get("userId");
            String orgId = (String) tokenData.get("org");
            if (!StringUtils.hasText(userId)) {
                response.getParams().setStatus(Constants.FAILED);
                response.setResponseCode(HttpStatus.UNAUTHORIZED);
                response.getParams().setErrMsg("Invalid auth token");
                return response;
            }
            Map<String, Object> result = new HashMap<>();
            result.putAll(org.apache.commons.lang3.StringUtils.isNotBlank(userId) ? getPersonalContentInfoFromCacheOrApi(userId, orgId, authToken) : Collections.emptyMap());
            response.setResult(result);
            return response;
        } catch (Exception e) {
            log.error("Error fetching personal content info: {}", e.getMessage(), e);
            response.getParams().setStatus(Constants.FAILED);
            response.setResponseCode(HttpStatus.INTERNAL_SERVER_ERROR);
            response.getParams().setErrMsg("Failed to fetch personal content info: " + e.getMessage());
            return response;
        }
    }

    private Map<String, Object> getPersonalContentInfoFromCacheOrApi(String userId, String orgId, String authToken) throws Exception {
        String redisKey = Constants.PERSONAL_CONTENT_INFO_REDIS_KEY_PREFIX + userId;
        String cached = redisCacheMgr.getFromCache(redisKey);
        if (StringUtils.hasText(cached)) {
            log.info("personalContentInfo cache HIT for userId: {}", userId);
            return objectMapper.readValue(cached, new TypeReference<Map<String, Object>>() {});
        }
        log.info("personalContentInfo cache MISS for userId: {}", userId);
        Map<String, Object> contentInfoMap = buildPersonalContentInfo(userId, orgId, authToken);
        redisCacheMgr.putInCache(redisKey, objectMapper.writeValueAsString(contentInfoMap));
        log.info("personalContentInfo cached for userId: {}", userId);
        return contentInfoMap;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> buildPersonalContentInfo(String userId, String orgId, String authToken) throws Exception {
        List<String> aparIds = new ArrayList<>();
        List<String> trainingPlanIds = new ArrayList<>();
        List<String> aiCbpIds = new ArrayList<>();
        ApiResponse cbPlanResponse = cbPlanLearnerService.getCBPlanListForUser(orgId, userId, true);
        if (cbPlanResponse != null
                && cbPlanResponse.getResult() != null
                && cbPlanResponse.getResult().containsKey(Constants.CONTENT)) {
            List<Map<String, Object>> plans = (List<Map<String, Object>>)
                    cbPlanResponse.getResult().get(Constants.CONTENT);
            if (!CollectionUtils.isEmpty(plans)) {
                 aparIds = plans.stream()
                        .filter(p -> Boolean.TRUE.equals(p.get(Constants.IS_APAR)))
                        .flatMap(p -> ((List<Map<String, Object>>) p.get(CONTENT_LIST)).stream())
                        .map(content -> (String) content.get(Constants.IDENTIFIER))
                        .toList();
                 aiCbpIds = plans.stream()
                        .filter(p -> !Boolean.TRUE.equals(p.get(Constants.IS_APAR)))
                        .filter(p -> Constants.PLAN_TYPE_AI_CBP.equalsIgnoreCase(String.valueOf(p.get(Constants.PLAN_TYPE))))
                        .flatMap(p -> ((List<Map<String, Object>>) p.get(CONTENT_LIST)).stream())
                        .map(content -> (String) content.get(Constants.IDENTIFIER))
                        .toList();
                 trainingPlanIds = plans.stream()
                        .filter(p -> !Boolean.TRUE.equals(p.get(Constants.IS_APAR)))
                        .filter(p -> !Constants.PLAN_TYPE_AI_CBP.equalsIgnoreCase(String.valueOf(p.get(Constants.PLAN_TYPE))))
                        .flatMap(p -> ((List<Map<String, Object>>) p.get(CONTENT_LIST)).stream())
                        .map(content -> (String) content.get(Constants.IDENTIFIER))
                        .toList();
            }
        }
        List<String> learningPathwayIds = getAssignedCourseCount(userId, Constants.LEARNING_PATHWAY, authToken);
        Map<String, Map<String, Object>> enrolmentDictionary = callEnrolmentDictionaryApi(authToken);
        List<String> caProgramIds = getFilteredCaProgramIdentifiers(userId, authToken, enrolmentDictionary);
        int caProgramCount = caProgramIds.size();
        List<String> standaloneAssessmentIds = getStandaloneAssessmentIdentifiersFromSystem();
        Map<String, Map<String, Object>> enrollmentDetails = callAssessmentEnrollmentDetailsApi(
                        authToken,
                        standaloneAssessmentIds);
        List<String> standaloneIds = filterStandaloneAssessmentIdentifiers(
                        standaloneAssessmentIds,
                        enrollmentDetails);
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.TRAINING_PLAN, trainingPlanIds.size());
        map.put(Constants.APAR, aparIds.size());
        map.put(Constants.AI_CBP, aiCbpIds.size());
        map.put(CA_PROGRAM, caProgramCount);
        map.put(LEARNING_PATHWAY_FIELD, learningPathwayIds.size());
        map.put(STANDALONE_ASSESSMENT, standaloneIds.size());

        Map<String, Object> contentIds = new HashMap<>();
        contentIds.put(Constants.TRAINING_PLAN, trainingPlanIds);
        contentIds.put(Constants.APAR, aparIds);
        contentIds.put(Constants.AI_CBP, aiCbpIds);
        contentIds.put(LEARNING_PATHWAY_FIELD, learningPathwayIds);
        contentIds.put(STANDALONE_ASSESSMENT, standaloneIds);
        contentIds.put(CA_PROGRAM, caProgramIds);
        Map<String, Object> moderatedContent =
                getModeratedContentIdentifiers(userId, orgId);

        List<String> moderatedContentIds =
                (List<String>) moderatedContent.get(IDENTIFIERS_KEY);

        Object moderatedContentCount =
                moderatedContent.get(COUNT_KEY);

        map.put(MODERATED_CONTENT, moderatedContentCount);
        contentIds.put(MODERATED_CONTENT, moderatedContentIds);
        map.put(CONTENT_IDS, contentIds);

        return map;
    }

    private Map<String, Object> getModeratedContentIdentifiers(
            String userId, String orgId) throws Exception {

        String redisKey =
                Constants.MODERATED_COURSE_COUNT_REDIS_KEY_PREFIX + userId;

        String cached = redisCacheMgr.getFromCache(redisKey);

        Map<String, Object> moderatedMap = new HashMap<>();

        if (StringUtils.hasText(cached)) {

            moderatedMap = objectMapper.readValue(
                    cached,
                    new TypeReference<Map<String, Object>>() {});

            if (moderatedMap.containsKey(orgId)
                    && MapUtils.isNotEmpty(moderatedMap)) {

                log.info(
                        "moderatedContentIdentifiers cache HIT for userId: {} orgId: {}",
                        userId, orgId);

                return (Map<String, Object>) moderatedMap.get(orgId);
            }

            log.info(
                    "orgId not in map for userId: {}, calling search API",
                    userId);

        } else {
            log.info(
                    "moderatedContentIdentifiers cache MISS for userId: {}",
                    userId);
        }

        Map<String, Object> userProfileDetails =
                userProfileServiceImpl.readUserProfile(userId, null);

        Map<String, Object> moderatedContent =
                getModeratedCourseIdentifiers(
                        orgId,
                        userProfileDetails);
        moderatedMap.put(orgId, moderatedContent);

        redisCacheMgr.putInCache(
                redisKey,
                objectMapper.writeValueAsString(moderatedMap));

        log.info(
                "moderatedContentIdentifiers updated in Redis for userId: {} orgId: {}",
                userId, orgId);

        return moderatedContent;
    }

    private List<String> getAssignedCourseCount(String userId, String courseCategory, String authToken) {
        try {
            Map<String, Object> request = new HashMap<>();
            request.put(Constants.COURSE_CATEGORY, courseCategory);
            ApiResponse response = getAssignedCoursesForUserByAdmin(userId, request, authToken);
            if (response != null && response.getResult() != null) {
                List<Map<String, Object>> courses = (List<Map<String, Object>>)
                        response.getResult().get(Constants.CONTENT);
                return courses.stream()
                        .map(course -> (String) course.get(Constants.IDENTIFIER))
                        .toList();
            }
        } catch (Exception e) {
            log.error("Error fetching count for courseCategory: {}, userId: {}, error: {}",
                    courseCategory, userId, e.getMessage());
        }
        return Collections.emptyList();
    }

    private Map<String, Object> getModeratedCourseIdentifiers(
            String orgId,
            Map<String, Object> userProfileDetails) {

        try {
            String requestBody =
                    String.format(moderatedCourseSearchRequest, orgId);

            Map<String, Object> requestMap =
                    objectMapper.readValue(
                            requestBody,
                            new TypeReference<Map<String, Object>>() {});

            Map<String, Object> request =
                    (Map<String, Object>) requestMap.get("request");

            Map<String, Object> filters =
                    (Map<String, Object>) request.get("filters");

            Object profileDetailsObject =
                    userProfileDetails.get("profiledetails");

            Map<String, Object> profileDetails = null;

            if (profileDetailsObject instanceof String profileDetailsStr
                    && StringUtils.hasText(profileDetailsStr)) {

                profileDetails = objectMapper.readValue(
                        profileDetailsStr,
                        new TypeReference<Map<String, Object>>() {});
            }

            String profileStatus =
                    profileDetails != null
                            ? (String) profileDetails.get("profileStatus")
                            : null;

            if (profileStatus == null
                    || profileStatus.isEmpty()
                    || !"VERIFIED".equalsIgnoreCase(profileStatus)) {

                filters.put(
                        "secureSettings.isVerifiedKarmayogi",
                        "No");
            }

            String searchUrl =
                    sbSearchServiceHost + sbCompositeV4Search;

            Map<String, Object> searchResponse =
                    outboundRequestHandlerService.fetchResultUsingPost(
                            searchUrl,
                            requestMap,
                            null);

            Map<String, Object> response = new HashMap<>();

            if (MapUtils.isNotEmpty(searchResponse)) {

                Map<String, Object> result =
                        (Map<String, Object>) searchResponse.get(
                                Constants.RESULT);

                if (result != null
                        && result.containsKey(Constants.CONTENT)) {

                    List<Map<String, Object>> contents =
                            (List<Map<String, Object>>)
                                    result.get(Constants.CONTENT);

                    List<String> identifiers = contents.stream()
                            .map(content ->
                                    (String) content.get(Constants.IDENTIFIER))
                            .toList();

                    response.put(IDENTIFIERS_KEY, identifiers);
                    response.put(COUNT_KEY, result.get(COUNT_KEY));

                    return response;
                }
            }

            response.put(IDENTIFIERS_KEY, Collections.emptyList());
            response.put(COUNT_KEY, 0);

            return response;

        } catch (Exception e) {
            log.error(
                    "Error fetching moderated course identifiers for orgId: {}",
                    orgId, e);

            Map<String, Object> response = new HashMap<>();
            response.put(IDENTIFIERS_KEY, Collections.emptyList());
            response.put(COUNT_KEY, 0);

            return response;
        }
    }

    private Map<String, Map<String, Object>> callEnrolmentDictionaryApi(
            String userToken) {

        Map<String, String> headers = new HashMap<>();
        headers.put(X_AUTH_TOKEN, userToken);

        Map<String, Object> apiResponse =
                outboundRequestHandlerService.fetchResultUsingGet(
                        lmsServiceHost + enrolmentDictionaryUrl,
                        headers);

        if (MapUtils.isEmpty(apiResponse)) {
            return Collections.emptyMap();
        }

        Map<String, Object> result =
                (Map<String, Object>) apiResponse.get(Constants.RESULT);

        if (result == null || result.get(Constants.RESPONSE) == null) {
            return Collections.emptyMap();
        }

        return (Map<String, Map<String, Object>>) result.get(Constants.RESPONSE);
    }

    private List<String> getFilteredCaProgramIdentifiers(
            String userId,
            String authToken,
            Map<String, Map<String, Object>> enrolmentDictionary) {

        try {
            Map<String, Object> request = new HashMap<>();
            request.put(Constants.COURSE_CATEGORY,
                    Constants.COURSE_CATEGORY_COMPREHENSIVE_ASSESSMENT_PROGRAM);

            ApiResponse response =
                    getAssignedCoursesForUserByAdmin(userId, request, authToken);

            if (response == null || response.getResult() == null) {
                return Collections.emptyList();
            }

            List<Map<String, Object>> assignedCourses =
                    (List<Map<String, Object>>) response.getResult().get(Constants.CONTENT);

            if (CollectionUtils.isEmpty(assignedCourses)) {
                return Collections.emptyList();
            }

            LocalDate today = LocalDate.now();
            List<String> identifiers = new ArrayList<>();

            for (Map<String, Object> course : assignedCourses) {
                String identifier = (String) course.get(Constants.IDENTIFIER);
                if (isCaProgramIdentifierEligible(course, identifier, today, enrolmentDictionary)) {
                    identifiers.add(identifier);
                }
            }

            return identifiers;

        } catch (Exception e) {
            log.error("Error filtering CA Program identifiers for userId: {}, error: {}",
                    userId, e.getMessage(), e);
            return Collections.emptyList();
        }
    }

    private boolean isCaProgramIdentifierEligible(Map<String, Object> course, String identifier, LocalDate today,
            Map<String, Map<String, Object>> enrolmentDictionary) {
        String endDate = (String) course.get(END_DATE_KEY);

        Map<String, Object> enrolment = enrolmentDictionary.get(identifier);

        if (!StringUtils.hasText(endDate)) {
            return true;
        }

        LocalDate contentEndDate = LocalDate.parse(endDate);

        if (contentEndDate.isBefore(today)) {
            return false;
        }

        return enrolment == null || !isCompleted(enrolment);
    }

    private List<String> getStandaloneAssessmentIdentifiersFromSystem() {
        try {

            Map<String, Object> requestMap = objectMapper.readValue(
                    standaloneAssessmentSearchRequest,
                    new TypeReference<Map<String, Object>>() {});

            String searchUrl = sbSearchServiceHost + sbCompositeV4Search;

            Map<String, Object> searchResponse =
                    outboundRequestHandlerService.fetchResultUsingPost(searchUrl, requestMap, null);

            if (MapUtils.isNotEmpty(searchResponse)) {

                Map<String, Object> result =
                        (Map<String, Object>) searchResponse.get(Constants.RESULT);

                if (result != null && result.containsKey(Constants.CONTENT)) {

                    List<Map<String, Object>> contents =
                            (List<Map<String, Object>>) result.get(Constants.CONTENT);

                    return contents.stream()
                            .map(content -> (String) content.get(Constants.IDENTIFIER))
                            .toList();
                }
            }

        } catch (Exception e) {
            log.error("Error fetching Standalone Assessment identifiers, error: {}",
                    e.getMessage(), e);
        }

        return Collections.emptyList();
    }

    private Map<String, Map<String, Object>> callAssessmentEnrollmentDetailsApi(
            String userToken,
            List<String> assessmentIds) {

        if (CollectionUtils.isEmpty(assessmentIds)) {
            return Collections.emptyMap();
        }

        Map<String, String> headers = new HashMap<>();
        headers.put(X_AUTH_TOKEN, userToken);

        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put("courseId", assessmentIds);

        Map<String, Object> request = new HashMap<>();
        request.put("request", requestBody);

        Map<String, Object> apiResponse =
                outboundRequestHandlerService.fetchResultUsingPost(
                        lmsServiceHost + enrollmentDetailsUrl,
                        request,
                        headers);

        if (MapUtils.isEmpty(apiResponse)) {
            return Collections.emptyMap();
        }

        Map<String, Object> result =
                (Map<String, Object>) apiResponse.get(Constants.RESULT);

        if (result == null) {
            return Collections.emptyMap();
        }

        List<Map<String, Object>> response =
                (List<Map<String, Object>>) result.get("courses");

        if (CollectionUtils.isEmpty(response)) {
            return Collections.emptyMap();
        }

        Map<String, Map<String, Object>> enrollmentDictionary =
                new HashMap<>();

        for (Map<String, Object> enrollment : response) {

            String courseId =
                    (String) enrollment.get("courseId");

            if (StringUtils.hasText(courseId)) {
                enrollmentDictionary.put(courseId, enrollment);
            }
        }

        return enrollmentDictionary;
    }

    private List<String> filterStandaloneAssessmentIdentifiers(
            List<String> assessmentIds,
            Map<String, Map<String, Object>> enrollmentDictionary) {

        if (CollectionUtils.isEmpty(assessmentIds)) {
            return Collections.emptyList();
        }

        List<String> identifiers = new ArrayList<>();

        for (String identifier : assessmentIds) {

            Map<String, Object> enrollment =
                    enrollmentDictionary.get(identifier);

            if (isEligibleStandaloneAssessment(enrollment)) {
                identifiers.add(identifier);
            }
        }

        return identifiers;
    }

    private boolean isEligibleStandaloneAssessment(Map<String, Object> enrollment) {
        if (MapUtils.isEmpty(enrollment)) {
            return false;
        }

        if (isCompleted(enrollment)) {
            return false;
        }

        return isBatchEndDateValidForStandalone(enrollment);
    }

    private boolean isCompleted(Map<String, Object> enrollment) {

        if (MapUtils.isEmpty(enrollment)) {
            return false;
        }

        Object statusObj = enrollment.get("status");
        Object completionPercentageObj =
                enrollment.get("completionPercentage");

        boolean completedByStatus =
                statusObj instanceof Number number
                        && number.intValue() == 2;

        boolean completedByPercentage =
                completionPercentageObj instanceof Number number
                        && number.intValue() == 100;

        return completedByStatus || completedByPercentage;
    }

    @SuppressWarnings("unchecked")
    private boolean isBatchEndDateValidForStandalone(
            Map<String, Object> enrollment) {

        if (MapUtils.isEmpty(enrollment)) {
            return false;
        }

        Object contentObj = enrollment.get("content");

        if (!(contentObj instanceof Map)) {
            return false;
        }

        Map<String, Object> content =
                (Map<String, Object>) contentObj;

        Object batchesObj = content.get("batches");

        if (!(batchesObj instanceof List)) {
            return false;
        }

        List<Map<String, Object>> batches =
                (List<Map<String, Object>>) batchesObj;

        LocalDate today = LocalDate.now();

        for (Map<String, Object> batch : batches) {
            if (isFutureBatchEndDate(batch, today)) {
                return true;
            }
        }

        return false;
    }

    private boolean isFutureBatchEndDate(Map<String, Object> batch, LocalDate today) {
        if (MapUtils.isEmpty(batch)) {
            return false;
        }

        Object endDateObj = batch.get("endDate");

        if (!(endDateObj instanceof String endDateStr)
                || !StringUtils.hasText(endDateStr)) {
            return false;
        }

        LocalDate endDate = LocalDate.parse(endDateStr);

        return !endDate.isBefore(today);
    }

    private Map<String, Object> buildPersonalContentInfoV2(String userId, String orgId, String authToken) throws Exception {
        List<String> aparIds = new ArrayList<>();
        List<String> trainingPlanIds = new ArrayList<>();
        List<String> aiCbpIds = new ArrayList<>();
        ApiResponse cbPlanResponse = fetchCbPlanDictionary(authToken);
        if (cbPlanResponse != null && cbPlanResponse.getResult() != null) {
            Map<String, List<CbPlanContentOccurrence>> aparContentList =
                (Map<String, List<CbPlanContentOccurrence>>) cbPlanResponse.getResult().get(Constants.RESPONSE_KEY_APAR_CONTENT_LIST);
            Map<String, List<CbPlanContentOccurrence>> nonAparContentList =
                (Map<String, List<CbPlanContentOccurrence>>) cbPlanResponse.getResult().get(Constants.RESPONSE_KEY_NON_APAR_CONTENT_LIST);
            Set<String> aiCbpContentIds = extractAiCbpContentIds(aparContentList, nonAparContentList);
            aparIds = filterNonAiCbpContent(aparContentList, aiCbpContentIds);
            trainingPlanIds = filterNonAiCbpContent(nonAparContentList, aiCbpContentIds);
            aiCbpIds = new ArrayList<>(aiCbpContentIds);
        }
        List<String> learningPathwayIds = getAssignedCourseCount(userId, Constants.LEARNING_PATHWAY, authToken);
        Map<String, Map<String, Object>> enrolmentDictionary = callEnrolmentDictionaryApi(authToken);
        List<String> caProgramIds = getFilteredCaProgramIdentifiers(userId, authToken, enrolmentDictionary);
        int caProgramCount = caProgramIds.size();
        List<String> standaloneAssessmentIds = getStandaloneAssessmentIdentifiersFromSystem();
        Map<String, Map<String, Object>> enrollmentDetails = callAssessmentEnrollmentDetailsApi(
                authToken,
                standaloneAssessmentIds);
        List<String> standaloneIds = filterStandaloneAssessmentIdentifiers(
                standaloneAssessmentIds,
                enrollmentDetails);
        Map<String, Object> map = new HashMap<>();
        map.put(Constants.TRAINING_PLAN, trainingPlanIds.size());
        map.put(Constants.APAR, aparIds.size());
        map.put(Constants.AI_CBP, aiCbpIds.size());
        map.put(CA_PROGRAM, caProgramCount);
        map.put(LEARNING_PATHWAY_FIELD, learningPathwayIds.size());
        map.put(STANDALONE_ASSESSMENT, standaloneIds.size());
        Map<String, Object> contentIds = new HashMap<>();
        contentIds.put(Constants.TRAINING_PLAN, trainingPlanIds);
        contentIds.put(Constants.APAR, aparIds);
        contentIds.put(Constants.AI_CBP, aiCbpIds);
        contentIds.put(LEARNING_PATHWAY_FIELD, learningPathwayIds);
        contentIds.put(STANDALONE_ASSESSMENT, standaloneIds);
        contentIds.put(CA_PROGRAM, caProgramIds);
        Map<String, Object> moderatedContent =
                getModeratedContentIdentifiers(userId, orgId);
        List<String> moderatedContentIds =
                (List<String>) moderatedContent.get("identifiers");
        Object moderatedContentCount =
                moderatedContent.get("count");
        map.put(MODERATED_CONTENT, moderatedContentCount);
        contentIds.put(MODERATED_CONTENT, moderatedContentIds);
        map.put(CONTENT_IDS, contentIds);
        return map;
    }

    /**
     * Fetches CB Plan dictionary from V3 API without content enrichment.
     * Creates and sends an API request with enrichment disabled for performance.
     *
     * @param authToken authentication token for the user
     * @return ApiResponse containing CB Plan dictionary with APAR and non-APAR content lists
     */
    private ApiResponse fetchCbPlanDictionary(String authToken) {
        Map<String, Object> request = new HashMap<>();
        request.put(Constants.REQUEST_PARAM_ENRICHMENT, false);
        ApiRequest apiRequest = new ApiRequest();
        apiRequest.setRequest(request);
        return cbPlanServiceV3.getCBPlanDictionaryForUser(apiRequest, authToken);
    }

    /**
     * Extracts all content IDs that belong to AI-CBP type plans from both APAR and non-APAR content lists.
     * A content is considered AI-CBP if at least one of its plan occurrences has planType = "AI-CBP".
     *
     * @param aparContentList map of APAR content IDs to their plan occurrences
     * @param nonAparContentList map of non-APAR content IDs to their plan occurrences
     * @return set of content IDs that appear in at least one AI-CBP plan
     */
    private Set<String> extractAiCbpContentIds(Map<String, List<CbPlanContentOccurrence>> aparContentList,
                                                Map<String, List<CbPlanContentOccurrence>> nonAparContentList) {
        Set<String> aiCbpContentIds = new HashSet<>();
        collectAiCbpContentIds(aparContentList, aiCbpContentIds);
        collectAiCbpContentIds(nonAparContentList, aiCbpContentIds);
        return aiCbpContentIds;
    }

    /**
     * Collects content IDs from a content list that have at least one AI-CBP plan occurrence.
     * Iterates through content entries and checks if any occurrence has planType matching "AI-CBP".
     *
     * @param contentList map of content IDs to their plan occurrences (can be null or empty)
     * @param aiCbpContentIds mutable set to accumulate AI-CBP content IDs
     */
    private void collectAiCbpContentIds(Map<String, List<CbPlanContentOccurrence>> contentList,
                                        Set<String> aiCbpContentIds) {
        if (CollectionUtils.isEmpty(contentList)) {
            return;
        }
        for (Map.Entry<String, List<CbPlanContentOccurrence>> entry : contentList.entrySet()) {
            boolean hasAiCbpPlan = entry.getValue().stream()
                .anyMatch(occ -> Constants.PLAN_TYPE_AI_CBP.equalsIgnoreCase(occ.getPlanType()));
            if (hasAiCbpPlan) {
                aiCbpContentIds.add(entry.getKey());
            }
        }
    }

    /**
     * Filters content list to exclude AI-CBP content IDs.
     * Returns all content IDs from the input list that are NOT in the AI-CBP exclusion set.
     *
     * @param contentList map of content IDs to their plan occurrences (can be null or empty)
     * @param aiCbpContentIds set of content IDs to exclude (AI-CBP content)
     * @return immutable list of content IDs excluding AI-CBP content, empty list if input is empty
     */
    private List<String> filterNonAiCbpContent(Map<String, List<CbPlanContentOccurrence>> contentList,
                                               Set<String> aiCbpContentIds) {
        if (CollectionUtils.isEmpty(contentList)) {
            return new ArrayList<>();
        }
        return contentList.keySet().stream()
            .filter(contentId -> !aiCbpContentIds.contains(contentId))
            .toList();
    }

}
