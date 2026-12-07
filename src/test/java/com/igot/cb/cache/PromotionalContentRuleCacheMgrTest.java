package com.igot.cb.cache;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.*;

import java.util.function.Consumer;

import com.igot.cb.cassandra.CassandraOperation;
import com.igot.cb.model.CachedAccessSettingRule;
import com.igot.cb.util.CbExtServerProperties;
import com.igot.cb.util.Constants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class PromotionalContentRuleCacheMgrTest {

    @Mock
    private CassandraOperation cassandraOperation;

    @Mock
    private CbExtServerProperties properties;

    private PromotionalContentRuleCacheMgr cacheMgr;

    @BeforeEach
    void setup() {
        lenient().when(properties.getPromotionalContentCacheMaxSize()).thenReturn(5000);
        lenient().when(properties.isPromotionalContentCacheWarmingEnabled()).thenReturn(false);
        lenient().when(properties.getPromotionalContentCacheBatchSize()).thenReturn(500);
        lenient().when(properties.getPromotionalContentCacheMaxQuerySize()).thenReturn(5000);
        cacheMgr = new PromotionalContentRuleCacheMgr(cassandraOperation, properties);
        ReflectionTestUtils.setField(cacheMgr, "promotionalContentRulesCacheExpiryMs", 3600000);
    }

    @Test
    void testGetAccessSettingRules_EmptyCache_LoadsFromCassandra() {
        List<Map<String, Object>> cassandraRecords = createCassandraRecords(3);
        mockForEachPromoRules(cassandraRecords);
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertNotNull(result);
        assertEquals(3, result.size());
    }

    @Test
    void testGetAccessSettingRules_ReturnsEmptyCollection_WhenNoDataAvailable() {
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void testGetAccessSettingRules_ReturnsCachedData_OnSubsequentCalls() {
        List<Map<String, Object>> cassandraRecords = createCassandraRecords(2);
        mockForEachPromoRules(cassandraRecords);
        Collection<CachedAccessSettingRule> result1 = cacheMgr.getAccessSettingRules();
        assertEquals(2, result1.size());
        reset(cassandraOperation);
        Collection<CachedAccessSettingRule> result2 = cacheMgr.getAccessSettingRules();
        assertEquals(2, result2.size());
        verify(cassandraOperation, never()).forEachRecordByProperties(
                anyString(), anyString(), any(), any(), any(), any(), any()
        );
    }

    @Test
    void testLoadAccessSettingRules_SkipsArchivedRecords() {
        Map<String, Object> archivedRecord = createCassandraRecordWithFullData("do_archived", "Course");
        archivedRecord.put(Constants.IS_ARCHIVED_KEY, true);
        Map<String, Object> activeRecord = createCassandraRecordWithFullData("do_active", "Course");

        mockForEachPromoRules(List.of(archivedRecord, activeRecord));

        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();

        assertEquals(1, result.size());
        assertEquals("do_active", result.iterator().next().getContextId());
    }

    @Test
    void testLoadAccessSettingRules_HandlesException() {
        doThrow(new RuntimeException("Database error"))
                .when(cassandraOperation)
                .forEachRecordByProperties(anyString(), anyString(), any(), any(), any(), any(), any());
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void testProcessAndCacheRule_WithValidContextData() {
        List<Map<String, Object>> cassandraRecords = List.of(
                createCassandraRecordWithFullData("do_test_123", "Course")
        );
        mockForEachPromoRules(cassandraRecords);
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(1, result.size());
        CachedAccessSettingRule rule = result.iterator().next();
        Map<String, Object> contextData = rule.getContextData();
        @SuppressWarnings("unchecked")
        Map<String, Object> accessControl = (Map<String, Object>) contextData.get("accessControlId");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> userGroups = (List<Map<String, Object>>) accessControl.get("userGroups");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> criteriaList = (List<Map<String, Object>>) userGroups.get(0).get("userGroupCriteriaList");
        Object criteriaValue = criteriaList.get(0).get("criteriaValue");
        assertInstanceOf(BitSet.class, criteriaValue);
        BitSet bitSet = (BitSet) criteriaValue;
        assertTrue(bitSet.get(1));
        assertTrue(bitSet.get(2));
        assertTrue(bitSet.get(3));
    }

    @Test
    void testProcessCriteria_WithNonIntegerValues() {
        String contextData = "{\"accessControlId\":{\"version\":1,\"userGroups\":[{\"userGroupId\":\"group-1\",\"userGroupName\":\"Group 1\",\"userGroupCriteriaList\":[{\"criteriaKey\":\"designation\",\"criteriaValue\":[\"1\",\"invalid\",\"3\",\"not-a-number\",\"5\"]}]}]}}";
        Map<String, Object> nonIntegerRecord = createCassandraRecord("do_non_integer", "Course", contextData);
        mockForEachPromoRules(List.of(nonIntegerRecord));
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(1, result.size());
        CachedAccessSettingRule rule = result.iterator().next();
        @SuppressWarnings("unchecked")
        Map<String, Object> accessControl = (Map<String, Object>) rule.getContextData().get("accessControlId");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> userGroups = (List<Map<String, Object>>) accessControl.get("userGroups");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> criteriaList = (List<Map<String, Object>>) userGroups.get(0).get("userGroupCriteriaList");
        BitSet bitSet = (BitSet) criteriaList.get(0).get("criteriaValue");
        assertTrue(bitSet.get(1));
        assertTrue(bitSet.get(3));
        assertTrue(bitSet.get(5));
        assertEquals(3, bitSet.cardinality());
    }

    @Test
    void testProcessContextData_WithNoAccessControl() {
        Map<String, Object> noAccessControlRecord = createCassandraRecord("do_no_access", "Course", "{}");
        mockForEachPromoRules(List.of(noAccessControlRecord));
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(1, result.size());
    }

    @Test
    void testCreateBitSetForAttribute_ValidIntegers() {
        List<Integer> values = Arrays.asList(1, 3, 5, 10);
        BitSet result = cacheMgr.createBitSetForAttribute(values);
        assertNotNull(result);
        assertTrue(result.get(1));
        assertTrue(result.get(3));
        assertTrue(result.get(5));
        assertTrue(result.get(10));
    }

    @Test
    void testCreateBitSetForAttribute_EmptyCollection() {
        List<Integer> values = List.of();
        BitSet result = cacheMgr.createBitSetForAttribute(values);
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void testCreateBitSetForAttribute_DuplicateValues() {
        List<Integer> values = Arrays.asList(1, 1, 2, 2, 3);
        BitSet result = cacheMgr.createBitSetForAttribute(values);
        assertNotNull(result);
        assertTrue(result.get(1));
        assertTrue(result.get(2));
        assertTrue(result.get(3));
        assertEquals(3, result.cardinality());
    }

    @Test
    void testCreateBitSetForAttribute_OutRangeAndNegativeValues() {
        List<Integer> values = Arrays.asList(1, -1, 1145607574, 2000000000, 3);
        BitSet result = cacheMgr.createBitSetForAttribute(values);
        assertNotNull(result);
        assertTrue(result.get(1));
        assertTrue(result.get(3));
        assertEquals(2, result.cardinality());
    }

    @Test
    void testProcessAndCacheRule_WithLargeValues_SkipsGracefully() {
        String contextData = "{\"accessControlId\":{\"version\":1,\"userGroups\":[{\"userGroupId\":\"group-1\",\"userGroupName\":\"Group 1\",\"userGroupCriteriaList\":[{\"criteriaKey\":\"designation\",\"criteriaValue\":[\"1\",\"1145607574\",\"-5\",\"invalid\"]}]}]}}";
        List<Map<String, Object>> records = List.of(createCassandraRecord("do_promo_1", "Course", contextData));
        mockForEachPromoRules(records);
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(1, result.size());
        CachedAccessSettingRule rule = result.iterator().next();
        Map<String, Object> accessControl = (Map<String, Object>) rule.getContextData().get("accessControlId");
        List<Map<String, Object>> userGroups = (List<Map<String, Object>>) accessControl.get("userGroups");
        List<Map<String, Object>> criteriaList = (List<Map<String, Object>>) userGroups.get(0).get("userGroupCriteriaList");
        BitSet bitSet = (BitSet) criteriaList.get(0).get("criteriaValue");
        assertNotNull(bitSet);
        assertTrue(bitSet.get(1));
        assertEquals(1, bitSet.cardinality());
    }

    @Test
    void testGetAccessSettingRules_NullCachedEntry_TriggersReload() {
        List<Map<String, Object>> cassandraRecords = createCassandraRecords(2);
        mockForEachPromoRules(cassandraRecords);
        // Prime the cache first via normal path.
        Collection<CachedAccessSettingRule> firstLoad = cacheMgr.getAccessSettingRules();
        assertEquals(2, firstLoad.size());
        // Swap the cache map implementation for one that permits null values,
        // then inject a null entry to force the null-check branch.
        cacheMgr.cacheMap = new HashMap<>();
        cacheMgr.cacheMap.put("null-key", null);
        reset(cassandraOperation);
        mockForEachPromoRules(createCassandraRecords(1));
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertNotNull(result);
        assertEquals(1, result.size());
    }

    @Test
    void testGetAccessSettingRules_ExpiredRule_TriggersReload() {
        List<Map<String, Object>> cassandraRecords = createCassandraRecords(1);
        mockForEachPromoRules(cassandraRecords);
        Collection<CachedAccessSettingRule> firstLoad = cacheMgr.getAccessSettingRules();
        assertEquals(1, firstLoad.size());
        // A negative TTL guarantees (now - cachedTimeMillis) > ttl is always true.
        ReflectionTestUtils.setField(cacheMgr, "promotionalContentRulesCacheExpiryMs", -1);
        reset(cassandraOperation);
        mockForEachPromoRules(createCassandraRecords(3));
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(3, result.size());
    }

    @Test
    void testGetAccessSettingRules_ExpiryCheckThrows_TriggersReload() {
        List<Map<String, Object>> cassandraRecords = createCassandraRecords(1);
        mockForEachPromoRules(cassandraRecords);
        Collection<CachedAccessSettingRule> firstLoad = cacheMgr.getAccessSettingRules();
        assertEquals(1, firstLoad.size());
        // Null TTL causes NPE during unboxing inside isExpired(), hitting the catch branch.
        ReflectionTestUtils.setField(cacheMgr, "promotionalContentRulesCacheExpiryMs", null);
        reset(cassandraOperation);
        mockForEachPromoRules(createCassandraRecords(2));
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(2, result.size());
    }

    @Test
    void testLoadAccessSettingRules_ReachesMaxQuerySize() {
        when(properties.getPromotionalContentCacheMaxQuerySize()).thenReturn(2);
        List<Map<String, Object>> cassandraRecords = createCassandraRecords(2);
        mockForEachPromoRules(cassandraRecords);
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertNotNull(result);
        assertEquals(2, result.size());
    }

    @Test
    void testProcessAndCacheRule_ExceptionDuringProcessing_IsCaughtAndRuleStillCached() {
        // accessControlId maps to a String instead of a Map, forcing a ClassCastException
        // inside processContextData(), which must be caught by processAndCacheRule().
        String contextData = "{\"accessControlId\":\"not-a-map\"}";
        Map<String, Object> cassandraRecord = createCassandraRecord("do_bad_cast", "Course", contextData);
        mockForEachPromoRules(List.of(cassandraRecord));
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(1, result.size());
        CachedAccessSettingRule rule = result.iterator().next();
        assertEquals("not-a-map", rule.getContextData().get("accessControlId"));
    }

    @Test
    void testProcessUserGroup_WithEmptyCriteriaList() {
        String contextData = "{\"accessControlId\":{\"userGroups\":[{\"userGroupId\":\"group-1\",\"userGroupName\":\"Group 1\",\"userGroupCriteriaList\":[]}]}}";
        Map<String, Object> cassandraRecord = createCassandraRecord("do_empty_criteria", "Course", contextData);
        mockForEachPromoRules(List.of(cassandraRecord));
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(1, result.size());
        CachedAccessSettingRule rule = result.iterator().next();
        @SuppressWarnings("unchecked")
        Map<String, Object> accessControl = (Map<String, Object>) rule.getContextData().get("accessControlId");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> userGroups = (List<Map<String, Object>>) accessControl.get("userGroups");
        @SuppressWarnings("unchecked")
        List<Object> criteriaList = (List<Object>) userGroups.get(0).get("userGroupCriteriaList");
        assertTrue(criteriaList.isEmpty());
    }

    @Test
    void testProcessCriteria_WithMissingCriteriaKey() {
        String contextData = "{\"accessControlId\":{\"userGroups\":[{\"userGroupId\":\"group-1\",\"userGroupName\":\"Group 1\",\"userGroupCriteriaList\":[{\"criteriaValue\":[\"1\",\"2\"]}]}]}}";
        Map<String, Object> cassandraRecord = createCassandraRecord("do_missing_key", "Course", contextData);
        mockForEachPromoRules(List.of(cassandraRecord));
        Collection<CachedAccessSettingRule> result = cacheMgr.getAccessSettingRules();
        assertEquals(1, result.size());
        CachedAccessSettingRule rule = result.iterator().next();
        @SuppressWarnings("unchecked")
        Map<String, Object> accessControl = (Map<String, Object>) rule.getContextData().get("accessControlId");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> userGroups = (List<Map<String, Object>>) accessControl.get("userGroups");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> criteriaList = (List<Map<String, Object>>) userGroups.get(0).get("userGroupCriteriaList");
        Object criteriaValue = criteriaList.get(0).get("criteriaValue");
        // Since criteriaKey is missing, processCriteria() returns early and never
        // converts the value into a BitSet.
        assertFalse(criteriaValue instanceof BitSet);
    }

    private List<Map<String, Object>> createCassandraRecords(int count) {
        List<Map<String, Object>> records = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            records.add(createCassandraRecordWithFullData("do_promo_" + i, "Course"));
        }
        return records;
    }

    private Map<String, Object> createCassandraRecord(String contextId, String contextIdType, String contextData) {
        Map<String, Object> createCassandraRecord = new HashMap<>();
        createCassandraRecord.put("contextId", contextId);
        createCassandraRecord.put("contextIdType", contextIdType);
        createCassandraRecord.put("contextData", contextData);
        createCassandraRecord.put("isArchived", false);
        return createCassandraRecord;
    }

    private Map<String, Object> createCassandraRecordWithFullData(String contextId, String contextIdType) {
        String contextData = "{\"accessControlId\":{\"version\":1,\"userGroups\":[{\"userGroupId\":\"group-1\",\"userGroupName\":\"Group 1\",\"userGroupCriteriaList\":[{\"criteriaKey\":\"designation\",\"criteriaValue\":[\"1\",\"2\",\"3\"]}]}]}}";
        return createCassandraRecord(contextId, contextIdType, contextData);
    }

    @SuppressWarnings("unchecked")
    private void mockForEachPromoRules(List<Map<String, Object>> records) {
        doAnswer(invocation -> {
            Consumer<Map<String, Object>> consumer = invocation.getArgument(6);
            records.forEach(consumer);
            return null;
        }).when(cassandraOperation).forEachRecordByProperties(
                eq(Constants.KEYSPACE_SUNBIRD_COURSE),
                eq(Constants.PROMOTIONAL_CONTENT_RULES),
                isNull(),
                isNull(),
                any(),
                any(),
                any()
        );
    }
}
