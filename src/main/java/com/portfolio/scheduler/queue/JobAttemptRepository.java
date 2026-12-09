package com.portfolio.scheduler.queue;

import com.portfolio.scheduler.domain.JobAttempt;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface JobAttemptRepository extends JpaRepository<JobAttempt, Long> {

    List<JobAttempt> findByJobIdOrderByAttemptAsc(String jobId);
}
