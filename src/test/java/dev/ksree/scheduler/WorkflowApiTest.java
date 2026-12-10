package dev.ksree.scheduler;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.notNullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

@AutoConfigureMockMvc
class WorkflowApiTest extends PostgresTestBase {

    @Autowired
    MockMvc mvc;

    private static final String VALID = """
            {"name":"order-processing",
             "tasks":[{"id":"payment","type":"echo"},{"id":"inventory","type":"echo"},
                      {"id":"notification","type":"echo"},{"id":"shipping","type":"echo"}],
             "dependencies":[["payment","inventory"],["payment","notification"],
                             ["inventory","shipping"],["notification","shipping"]]}
            """;

    private String createValid() throws Exception {
        MvcResult r = mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content(VALID))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", containsString("/api/v1/workflows/")))
                .andExpect(jsonPath("$.id", notNullValue()))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andReturn();
        String body = r.getResponse().getContentAsString();
        return body.replaceAll(".*\"id\":\"([^\"]+)\".*", "$1");
    }

    private void assertBadRequest(String body, String messageFragment) throws Exception {
        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error", containsString(messageFragment)));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM workflows", Integer.class))
                .as("a rejected request must write nothing").isZero();
    }

    @Test
    void createThenReadWorkflowTasksAndEvents() throws Exception {
        String id = createValid();

        mvc.perform(get("/api/v1/workflows/" + id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("order-processing"))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.failurePolicy").value("SKIP_DESCENDANTS"))
                .andExpect(jsonPath("$.taskCounts.PENDING").value(1))
                .andExpect(jsonPath("$.taskCounts.BLOCKED").value(3))
                .andExpect(jsonPath("$.taskCounts.SKIPPED").value(0));

        mvc.perform(get("/api/v1/workflows/" + id + "/tasks"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(4)))
                .andExpect(jsonPath("$[?(@.key=='shipping')].status").value("BLOCKED"))
                .andExpect(jsonPath("$[?(@.key=='shipping')].dependsOn[0]").value("inventory"))
                .andExpect(jsonPath("$[?(@.key=='shipping')].dependsOn[1]").value("notification"))
                .andExpect(jsonPath("$[?(@.key=='payment')].status").value("PENDING"));

        mvc.perform(get("/api/v1/workflows/" + id + "/events"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(5)))
                .andExpect(jsonPath("$[0].type").value("WORKFLOW_CREATED"))
                .andExpect(jsonPath("$[1].type").value("CREATED"));
    }

    @Test
    void eventsCanBePagedByLastSeenId() throws Exception {
        String id = createValid();
        mvc.perform(get("/api/v1/workflows/" + id + "/events").param("limit", "2"))
                .andExpect(jsonPath("$", hasSize(2)));
        long lastId = jdbc.queryForObject(
                "SELECT id FROM job_events ORDER BY id LIMIT 1 OFFSET 1", Long.class);
        mvc.perform(get("/api/v1/workflows/" + id + "/events").param("after", String.valueOf(lastId)))
                .andExpect(jsonPath("$", hasSize(3)));
    }

    @Test
    void cyclicGraphIsRejectedWith400() throws Exception {
        assertBadRequest("""
                {"name":"x","tasks":[{"id":"a","type":"echo"},{"id":"b","type":"echo"}],
                 "dependencies":[["a","b"],["b","a"]]}""", "cycle");
    }

    @Test
    void emptyTaskListIsRejectedWith400() throws Exception {
        assertBadRequest("{\"name\":\"x\",\"tasks\":[]}", "tasks");
    }

    @Test
    void missingNameIsRejectedWith400() throws Exception {
        assertBadRequest("{\"tasks\":[{\"id\":\"a\",\"type\":\"echo\"}]}", "name");
    }

    @Test
    void taskWithoutTypeIsRejectedWith400() throws Exception {
        assertBadRequest("{\"name\":\"x\",\"tasks\":[{\"id\":\"a\"}]}", "type");
    }

    @Test
    void dependencyOnUnknownTaskIsRejectedWith400() throws Exception {
        assertBadRequest("""
                {"name":"x","tasks":[{"id":"a","type":"echo"}],"dependencies":[["a","ghost"]]}""", "ghost");
    }

    @Test
    void malformedDependencyPairIsRejectedWith400() throws Exception {
        assertBadRequest("""
                {"name":"x","tasks":[{"id":"a","type":"echo"}],"dependencies":[["a"]]}""", "pair");
    }

    @Test
    void duplicateTaskIdIsRejectedWith400() throws Exception {
        assertBadRequest("""
                {"name":"x","tasks":[{"id":"a","type":"echo"},{"id":"a","type":"echo"}]}""", "duplicate");
    }

    @Test
    void unknownFailurePolicyIsRejectedWith400() throws Exception {
        assertBadRequest("""
                {"name":"x","failurePolicy":"YOLO","tasks":[{"id":"a","type":"echo"}]}""", "failurePolicy");
    }

    @Test
    void zeroMaxAttemptsIsRejectedWith400() throws Exception {
        assertBadRequest("""
                {"name":"x","tasks":[{"id":"a","type":"echo","maxAttempts":0}]}""", "maxAttempts");
    }

    @Test
    void malformedJsonIsRejectedWith400() throws Exception {
        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("{not json"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void unknownWorkflowIs404OnEveryEndpoint() throws Exception {
        String missing = "00000000-0000-0000-0000-000000000000";
        mvc.perform(get("/api/v1/workflows/" + missing)).andExpect(status().isNotFound());
        mvc.perform(get("/api/v1/workflows/" + missing + "/tasks")).andExpect(status().isNotFound());
        mvc.perform(get("/api/v1/workflows/" + missing + "/events")).andExpect(status().isNotFound());
    }

    @Test
    void malformedIdIs400() throws Exception {
        mvc.perform(get("/api/v1/workflows/not-a-uuid")).andExpect(status().isBadRequest());
    }

    @Test
    void taskPriorityOutsideTheAllowedRangeIsRejectedWith400() throws Exception {
        assertBadRequest("""
                {"name":"x","tasks":[{"id":"a","type":"echo","priority":101}]}""", "priority");
    }

    @Test
    void taskPriorityAndStartTimeAreAcceptedAndShownBack() throws Exception {
        MvcResult r = mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("""
                {"name":"x","tasks":[{"id":"a","type":"echo","priority":7,"runAt":"2099-01-01T00:00:00Z"}]}"""))
                .andExpect(status().isCreated()).andReturn();
        String id = r.getResponse().getContentAsString().replaceAll(".*\"id\":\"([^\"]+)\".*", "$1");

        mvc.perform(get("/api/v1/workflows/" + id + "/tasks"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].priority").value(7))
                .andExpect(jsonPath("$[0].basePriority").value(7))
                .andExpect(jsonPath("$[0].runAt").value("2099-01-01T00:00:00Z"));
    }

    @Test
    void unreadableStartTimeIsRejectedWith400() throws Exception {
        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("""
                {"name":"x","tasks":[{"id":"a","type":"echo","runAt":"tomorrow"}]}"""))
                .andExpect(status().isBadRequest());
    }

    @Test
    void jobPriorityIsStoredAndRangeChecked() throws Exception {
        MvcResult r = mvc.perform(post("/jobs").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"type\":\"echo\",\"priority\":42}"))
                .andExpect(status().is2xxSuccessful()).andReturn();
        String id = r.getResponse().getContentAsString().replaceAll(".*\"id\":\"([^\"]+)\".*", "$1");
        mvc.perform(get("/jobs/" + id)).andExpect(jsonPath("$.priority").value(42));

        mvc.perform(post("/jobs").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"type\":\"echo\",\"priority\":101}"))
                .andExpect(status().isBadRequest());
    }
}
