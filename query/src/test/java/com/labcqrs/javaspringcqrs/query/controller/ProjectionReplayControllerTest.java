package com.labcqrs.javaspringcqrs.query.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import com.labcqrs.javaspringcqrs.common.delivery.InvalidPayloadCorrectionException;
import com.labcqrs.javaspringcqrs.query.consumer.ProjectionQuarantine;
import com.labcqrs.javaspringcqrs.query.consumer.ProjectionReplay;

class ProjectionReplayControllerTest {
    @Test
    void invalidCorrectionReturnsBadRequestWithoutExposingPayloadDetails() throws Exception {
        var replay = mock(ProjectionReplay.class);
        var controller = new ProjectionReplayController(replay, mock(ProjectionQuarantine.class), "test");
        var mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new ProjectionReplayExceptionHandler()).build();
        when(replay.correctPayload(any())).thenThrow(new InvalidPayloadCorrectionException("Invalid payload"));

        mvc.perform(put("/internal/dlt/payload").header("Authorization", "Bearer test")
                        .contentType(MediaType.APPLICATION_JSON).content("""
                                {"stage":"projection","sourceId":"tp-query:0:2","productKey":"42",
                                 "replayVersion":0,"payload":43}
                                """))
                .andExpect(status().isBadRequest()).andExpect(content().string(""));
    }
}
