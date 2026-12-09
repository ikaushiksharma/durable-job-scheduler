package com.portfolio.scheduler.cron;

import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;

public interface CronScheduleRepository extends JpaRepository<CronSchedule, String> {

    List<CronSchedule> findByEnabledTrue();

    Optional<CronSchedule> findByName(String name);
}
