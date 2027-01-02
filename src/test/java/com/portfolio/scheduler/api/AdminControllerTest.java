package com.portfolio.scheduler.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.portfolio.scheduler.cron.CronScheduleRepository;
import java.time.Clock;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class AdminControllerTest {

    private final CronScheduleRepository schedules = mock();
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(
            new AdminController(null, null, schedules, null, null, Clock.systemUTC())).build();

    private ResultActions create(String name, String cron, String timezone) throws Exception {
        return mvc.perform(post("/admin/cron").contentType(MediaType.APPLICATION_JSON).content("""
                {"name":"%s","jobType":"send-email","cronExpression":"%s","timezone":"%s"}
                """.formatted(name, cron, timezone)));
    }

    @ParameterizedTest
    @CsvSource({
            "nightly, not a cron, UTC",
            "nightly, 0 0 3 * *, UTC",
            "nightly, 0 0 3 * * *, Mars/Olympus",
            "'', 0 0 3 * * *, UTC"})
    @DisplayName("a schedule that could never run is refused, not saved")
    void rejectsInvalidSchedules(String name, String cron, String timezone) throws Exception {
        create(name, cron, timezone).andExpect(status().isBadRequest());

        verify(schedules, never()).save(any());
    }

    @Test
    @DisplayName("a valid schedule is saved")
    void acceptsValidSchedule() throws Exception {
        when(schedules.save(any())).thenAnswer(call -> call.getArgument(0));

        create("nightly", "0 0 3 * * *", "Asia/Kolkata").andExpect(status().isOk());
    }
}
