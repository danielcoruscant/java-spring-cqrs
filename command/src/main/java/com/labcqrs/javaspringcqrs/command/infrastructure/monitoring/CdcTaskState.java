package com.labcqrs.javaspringcqrs.command.infrastructure.monitoring;

import tools.jackson.databind.JsonNode;

/** Uma tarefa em transição ou uma pausa administrativa não autorizam restart. */
enum CdcTaskState {
    RUNNING, FAILED, UNKNOWN;

    static CdcTaskState from(JsonNode status) {
        var tasks = status.path("tasks");
        if (!"RUNNING".equals(status.path("connector").path("state").asString(""))
                || !tasks.isArray() || tasks.isEmpty()) {
            return UNKNOWN;
        }
        var result = RUNNING;
        for (var task : tasks) {
            String state = task.path("state").asString("");
            if ("FAILED".equals(state)) {
                return FAILED;
            }
            if (!"RUNNING".equals(state)) {
                result = UNKNOWN;
            }
        }
        return result;
    }
}
