package com.example.workflowtracker;

import com.example.workflowtracker.service.WorkflowService;
import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

@SpringBootTest(properties = {
        "workflow.acknowledgement-timeout=PT1H",
        "workflow.scheduler.enabled=false",
        "workflow.scheduler.batch-size=1",
        "workflow.outbox.publisher.enabled=false"
})
@AutoConfigureMockMvc
@Testcontainers
class WorkflowConcurrencyIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    private MockMvc mockMvc;
    @Autowired
    private WorkflowService workflowService;
    @Autowired
    private JdbcTemplate jdbc;
    @Autowired
    private TransactionTemplate transaction;

    @DynamicPropertySource
    static void databaseProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @BeforeEach
    void clearDatabase() {
        jdbc.execute("truncate workflow_events cascade");
    }

    @Test
    void completesOnceWhenTheLastTwoServicesAcknowledgeTogether() throws Exception {
        String id = createWorkflow();

        List<Integer> statuses = runTogether(
                () -> acknowledge(id, "billing"), () -> acknowledge(id, "shipping"));

        assertThat(statuses).containsExactly(200, 200);
        assertThat(statusOf(id)).isEqualTo("COMPLETED");
        assertThat(outboxEvents()).containsExactly("WORKFLOW_COMPLETED");
    }

    @Test
    void rejectsOneOfTwoIdenticalAcknowledgementsArrivingTogether() throws Exception {
        String id = createWorkflow();

        List<Integer> statuses = runTogether(
                () -> acknowledge(id, "billing"), () -> acknowledge(id, "billing"));

        assertThat(statuses).containsExactlyInAnyOrder(200, 409);
        assertThat(statusOf(id)).isEqualTo("PENDING");
    }

    @Test
    void recordsEachFailureOnceWhenTwoSchedulersRunTogether() throws Exception {
        createWorkflow();
        createWorkflow();
        makeAllOverdue();

        runTogether(workflowService::failOverdue, workflowService::failOverdue);
        workflowService.failOverdue();

        assertThat(outboxEvents()).containsExactly("WORKFLOW_FAILED", "WORKFLOW_FAILED");
        assertThat(jdbc.queryForObject(
                "select count(distinct aggregate_id) from outbox_events", Integer.class)).isEqualTo(2);
    }

    @Test
    void overdueJobLocksOnlyItsOwnBatch() throws Exception {
        createWorkflow();
        createWorkflow();
        createWorkflow();
        makeAllOverdue();

        transaction.executeWithoutResult(status -> {
            assertThat(workflowService.failOverdue()).isEqualTo(1);
            assertThat(countUnlockedFromAnotherConnection()).isEqualTo(2);
        });
    }

    /**
     * Holds every workflow row until both calls are waiting for a lock, then releases them.
     * This forces the overlap, so the result does not depend on thread timing.
     */
    private <T> List<T> runTogether(Callable<T> first, Callable<T> second) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<T>> calls = transaction.execute(status -> {
                jdbc.queryForList("select id from workflow_events for update");
                List<Future<T>> started = List.of(pool.submit(first), pool.submit(second));
                waitUntilTwoSessionsAreBlocked();
                return started;
            });
            return List.of(calls.get(0).get(10, TimeUnit.SECONDS), calls.get(1).get(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
    }

    private void waitUntilTwoSessionsAreBlocked() {
        Instant giveUp = Instant.now().plus(Duration.ofSeconds(10));
        while (Instant.now().isBefore(giveUp)) {
            Integer blocked = jdbc.queryForObject(
                    "select count(distinct pid) from pg_locks where not granted", Integer.class);
            if (blocked != null && blocked == 2) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(ex);
            }
        }
        throw new AssertionError("both calls should be waiting for the workflow row lock");
    }

    private int countUnlockedFromAnotherConnection() {
        ExecutorService other = Executors.newSingleThreadExecutor();
        try {
            return other.submit(() -> jdbc.queryForList(
                    "select id from workflow_events for update skip locked").size()).get(10, TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        } finally {
            other.shutdownNow();
        }
    }

    private String createWorkflow() throws Exception {
        String response = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(APPLICATION_JSON)
                        .content("""
                                {"eventId": "%s", "targetServices": ["billing", "shipping"]}
                                """.formatted(UUID.randomUUID())))
                .andReturn().getResponse().getContentAsString();
        return JsonPath.read(response, "$.workflowId");
    }

    private int acknowledge(String id, String service) throws Exception {
        return mockMvc.perform(post("/api/v1/workflows/{id}/acknowledge", id)
                        .contentType(APPLICATION_JSON)
                        .content("{\"serviceName\":\"" + service + "\"}"))
                .andReturn().getResponse().getStatus();
    }

    private void makeAllOverdue() {
        jdbc.update("update workflow_events set ack_deadline = now() - interval '1 hour'");
    }

    private String statusOf(String id) {
        return jdbc.queryForObject("select status from workflow_events where id = ?::uuid", String.class, id);
    }

    private List<String> outboxEvents() {
        return jdbc.queryForList("select event_type from outbox_events", String.class);
    }
}
