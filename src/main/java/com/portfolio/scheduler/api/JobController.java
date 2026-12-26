package com.portfolio.scheduler.api;

import com.portfolio.scheduler.domain.Job;
import com.portfolio.scheduler.domain.JobStatus;
import com.portfolio.scheduler.queue.JobAttemptRepository;
import com.portfolio.scheduler.queue.JobQueue;
import com.portfolio.scheduler.queue.JobRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.data.domain.Limit;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/jobs")
public class JobController {

    private final JobQueue queue;
    private final JobRepository jobs;
    private final JobAttemptRepository attempts;

    public JobController(JobQueue queue, JobRepository jobs, JobAttemptRepository attempts) {
        this.queue = queue;
        this.jobs = jobs;
        this.attempts = attempts;
    }

    @PostMapping
    public ResponseEntity<JobView> enqueue(@Valid @RequestBody EnqueueRequest request) {
        var job = queue.enqueue(
                request.jobType(),
                request.payload(),
                request.delaySeconds() == null ? Duration.ZERO : Duration.ofSeconds(request.delaySeconds()),
                request.idempotencyKey(),
                request.maxAttempts() == null ? 5 : request.maxAttempts(),
                request.priority() == null ? 100 : request.priority());

        return ResponseEntity.status(HttpStatus.CREATED).body(JobView.from(job));
    }

    @GetMapping("/{id}")
    public ResponseEntity<JobView> get(@PathVariable String id) {
        return jobs.findById(id).map(JobView::from).map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    /** Full attempt history — what actually happened, as opposed to the job's current state. */
    @GetMapping("/{id}/attempts")
    public List<Map<String, Object>> history(@PathVariable String id) {
        return attempts.findByJobIdOrderByAttemptAsc(id).stream()
                .map(a -> Map.<String, Object>of(
                        "attempt", a.getAttempt(),
                        "worker", a.getWorkerId() == null ? "" : a.getWorkerId(),
                        "outcome", a.getOutcome(),
                        "error", a.getError() == null ? "" : a.getError(),
                        "startedAt", a.getStartedAt().toString()))
                .toList();
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> cancel(@PathVariable String id) {
        queue.cancel(id);
        return ResponseEntity.noContent().build();
    }

    /** Operator replay of a single dead job. */
    @PostMapping("/{id}/replay")
    public ResponseEntity<JobView> replay(@PathVariable String id) {
        queue.replay(id);
        return jobs.findById(id).map(JobView::from).map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    /** Cancelling a finished job or replaying a live one is the caller's mistake, not a server error. */
    @ExceptionHandler(IllegalStateException.class)
    public ProblemDetail invalidTransition(IllegalStateException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    public record EnqueueRequest(
            @NotBlank String jobType,
            Object payload,
            Long delaySeconds,
            String idempotencyKey,
            @Min(1) Integer maxAttempts,
            Integer priority) {
    }

    public record JobView(String id, String jobType, String status, int attempts, int maxAttempts,
                          Instant runAt, String lastError, String leasedBy, Instant leasedUntil) {

        static JobView from(Job job) {
            return new JobView(job.getId(), job.getJobType(), job.getStatus().name(),
                    job.getAttempts(), job.getMaxAttempts(), job.getRunAt(),
                    job.getLastError(), job.getLeasedBy(), job.getLeasedUntil());
        }
    }
}
