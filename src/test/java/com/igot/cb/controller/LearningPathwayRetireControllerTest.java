package com.igot.cb.controller;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import com.igot.cb.model.ApiResponse;
import com.igot.cb.service.LearningPathwayRetireService;

@ExtendWith(MockitoExtension.class)
class LearningPathwayRetireControllerTest {

    @Mock
    private LearningPathwayRetireService learningPathwayRetireService;

    @InjectMocks
    private LearningPathwayRetireController controller;

    @Test
    void testRetireLearningPathway_Success() {
        String contentId = "content123";
        String authToken = "Bearer token";

        ApiResponse mockResponse = new ApiResponse();
        mockResponse.setResponseCode(HttpStatus.OK);
        when(learningPathwayRetireService.retireLearningPathway(authToken, contentId)).thenReturn(mockResponse);

        ResponseEntity<ApiResponse> result = controller.retireLearningPathway(contentId, authToken);

        assertNotNull(result);
        assertEquals(HttpStatus.OK, result.getStatusCode());
        assertEquals(mockResponse, result.getBody());
        verify(learningPathwayRetireService).retireLearningPathway(authToken, contentId);
    }

    @Test
    void testRetireLearningPathway_Failure() {
        String contentId = "content456";
        String authToken = "Bearer token";

        ApiResponse mockResponse = new ApiResponse();
        mockResponse.setResponseCode(HttpStatus.BAD_REQUEST);
        when(learningPathwayRetireService.retireLearningPathway(authToken, contentId)).thenReturn(mockResponse);

        ResponseEntity<ApiResponse> result = controller.retireLearningPathway(contentId, authToken);

        assertEquals(HttpStatus.BAD_REQUEST, result.getStatusCode());
        assertEquals(mockResponse, result.getBody());
    }
}
