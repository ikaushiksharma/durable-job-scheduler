package com.portfolio.scheduler.handler;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Maps {@code job_type} to its handler.
 *
 * <p>Built once at startup from every {@link JobHandler} bean, and duplicate types fail the
 * application rather than silently picking one. A duplicate handler is always a bug, and discovering
 * it at startup costs seconds; discovering it in production means half the jobs of that type ran the
 * wrong code with no error anywhere.
 */
@Component
public class JobHandlerRegistry {

    private static final Logger log = LoggerFactory.getLogger(JobHandlerRegistry.class);

    private final Map<String, JobHandler> handlers;

    public JobHandlerRegistry(List<JobHandler> discovered) {
        var duplicates = discovered.stream()
                .collect(Collectors.groupingBy(JobHandler::jobType, Collectors.counting()))
                .entrySet().stream()
                .filter(e -> e.getValue() > 1)
                .map(Map.Entry::getKey)
                .toList();

        if (!duplicates.isEmpty()) {
            throw new IllegalStateException("Duplicate JobHandler registrations for types: " + duplicates);
        }

        this.handlers = discovered.stream()
                .collect(Collectors.toUnmodifiableMap(JobHandler::jobType, Function.identity()));

        log.info("Registered {} job handlers: {}", handlers.size(), handlers.keySet());
    }

    public Optional<JobHandler> find(String jobType) {
        return Optional.ofNullable(handlers.get(jobType));
    }

    public java.util.Set<String> registeredTypes() {
        return handlers.keySet();
    }
}
