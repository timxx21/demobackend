package com.example.demo.controller;

import com.example.demo.dto.OutboxEvent;
import com.example.demo.dto.TaskRequest;
import com.example.demo.dto.TaskResponse;
import com.example.demo.repository.CheckResultRepository;
import com.example.demo.repository.OutboxRepository;
import com.example.demo.repository.TaskRepository;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/task")
public class TaskController {

    private final TaskRepository taskRepository;
    private final OutboxRepository outboxRepository; // Внедряем твой outbox
    private final CheckResultRepository checkResultRepository;
    // Конструктор внедрения зависимостей для двух репозиториев
    public TaskController(TaskRepository taskRepository, OutboxRepository outboxRepository, CheckResultRepository checkResultRepository) {
        this.taskRepository = taskRepository;
        this.outboxRepository = outboxRepository;
        this.checkResultRepository = checkResultRepository;
    }
    // Внедряем CheckResultRepository в конструктор TaskController и добавляем метод:

    @GetMapping("/{taskId}")
    public ResponseEntity<?> getTaskStatus(@PathVariable UUID taskId) {
        var taskOpt = taskRepository.findById(taskId);
        if (taskOpt.isEmpty()) {
            return ResponseEntity.notFound().build();
        }

        var results = checkResultRepository.findByTaskId(taskId);

        // Возвращаем и статус самой задачи, и список всех проверенных сайтов!
        return ResponseEntity.ok(java.util.Map.of(
                "task", taskOpt.get(),
                "results", results
        ));
    }
    @PostMapping
    @Transactional // Гарантирует, что и задача, и outbox запишутся вместе
    public ResponseEntity<TaskResponse> createTask(@RequestBody TaskRequest request) {

        // 1. Собираем объект задачи. Передаем null в ID (база сгенерирует сама)
        List<String> uniqueUrls = new java.util.ArrayList<>(new java.util.LinkedHashSet<>(request.getUrls()));

        TaskResponse task = new TaskResponse(
                null,
                "QUEUED",
                uniqueUrls.size()
        );
        TaskResponse savedTask = taskRepository.save(task);

        OutboxEvent event = new OutboxEvent();
        event.setTaskId(savedTask.getTask_id());
        event.setUrls(uniqueUrls);
        event.setStatus("QUEUED");
        outboxRepository.save(event);


        // 4. Возвращаем клиенту объект savedTask, там уже будет красивый ID, а не null
        return new ResponseEntity<>(savedTask, HttpStatus.CREATED);
    }
}
