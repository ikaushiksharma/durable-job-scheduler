package com.portfolio.scheduler.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.portfolio.scheduler.config.SchedulerProperties;
import com.portfolio.scheduler.leader.LeaderElector;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class WorkerPoolTest {

    @Test
    @DisplayName("a worker claims only the job it is about to run, so no lease runs out in a queue")
    void claimsOneJobAtATime() {
        JobExecutor executor = mock();
        LeaderElector elector = mock();
        when(elector.instanceId()).thenReturn("worker-1");
        when(executor.claim(any(), eq(1))).thenReturn(List.of());

        var pool = new WorkerPool(executor, new SchedulerProperties(), elector, new SimpleMeterRegistry());

        assertThat(pool.pollOnce()).isZero();
        verify(executor).claim("worker-1", 1);
    }
}
