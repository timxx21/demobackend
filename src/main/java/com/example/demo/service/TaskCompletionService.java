package com.example.demo.service;

import com.example.demo.dto.CheckResult;
import com.example.demo.repository.CheckResultRepository;
import com.example.demo.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
public class TaskCompletionService {

    private final CheckResultRepository checkResultRepository;
    private final TaskRepository taskRepository;

    @Transactional
    public void recordOutcome(UUID taskId, String targetUrl, int httpCode, int attempts, String failureReason) {
        CheckResult entry = new CheckResult();
        entry.setTaskId(taskId);
        entry.setUrl(targetUrl);
        entry.setStatusCode(httpCode);
        entry.setAvailable(httpCode >= 200 && httpCode < 400);
        entry.setRetryCount(attempts);
        entry.setErrorMessage(failureReason);
        checkResultRepository.save(entry);

        taskRepository.findByIdForUpdate(taskId).ifPresent(parentTask -> {
            long finishedUrls = checkResultRepository.countByTaskId(taskId);
            if (finishedUrls >= parentTask.getUrls_count()) {
                parentTask.setStatus("COMPLETED");
                taskRepository.save(parentTask);
            }
        });
    }
}
