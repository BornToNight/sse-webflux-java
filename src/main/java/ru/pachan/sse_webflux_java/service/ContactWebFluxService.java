package ru.pachan.sse_webflux_java.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.FluxSink;
import ru.pachan.sse_webflux_java.dto.PendingEvent;
import ru.pachan.sse_webflux_java.util.ResponseException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;

@Slf4j
@Service
public class ContactWebFluxService {

    private final ConcurrentMap<String, FluxSink<ServerSentEvent<Object>>> subscriptions = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Queue<PendingEvent>> pendingEvents = new ConcurrentHashMap<>();


    public void addSubscription(String agentId, FluxSink<ServerSentEvent<Object>> sink) {
        FluxSink<ServerSentEvent<Object>> oldSink = subscriptions.get(agentId);

        if (isSinkActive(oldSink)) {
            oldSink.complete();
        }

        subscriptions.put(agentId, sink);
        log.info("Открытие соединения");

        sendPendingEvents(agentId, sink);

    }

    public void removeSubscription(String agentId, boolean isFromDispose) {
        log.info("Разрыв соединения");
        FluxSink<ServerSentEvent<Object>> sink = subscriptions.get(agentId);
        subscriptions.remove(agentId);

        // Убираем цикличность
        if (isSinkActive(sink) && !isFromDispose) {
            sink.complete();
        }
    }

    public void sendContact(String agentId, String eventName, Object data) {
        FluxSink<ServerSentEvent<Object>> sink = subscriptions.get(agentId);
        if (isSinkActive(sink)) {
            log.info("Отправляем");
            ServerSentEvent<Object> event = ServerSentEvent.builder()
                    .event(eventName)
                    .data(data)
                    .build();
            sink.next(event);
            if (!isSinkActive(sink)) {
                log.info("Не найдено соединение ЫААААААААААААААААААААААААААА");
                addPendingEvent(agentId, eventName, data, Instant.now());
                ResponseException.notFound("Не найдено открытое соединение");
            }
        } else {
            log.info("Не найдено соединение");
            addPendingEvent(agentId, eventName, data, Instant.now());
            ResponseException.notFound("Не найдено открытое соединение");
        }
    }

    private static boolean isSinkActive(FluxSink<ServerSentEvent<Object>> sink) {
        return sink != null && !sink.isCancelled();
    }

    @Async
    @Scheduled(
            initialDelay = 300000,
            fixedDelay = 300000
    )
    protected void cleanupExpiredEvents() {
        log.info("cleanup, before - {}", pendingEvents.size());
        pendingEvents.forEach((key, value) -> log.info("size IN - {}; size - {}", key, value.size()));

        pendingEvents.entrySet().removeIf(entry -> {
            String agentId = entry.getKey();
            Queue<PendingEvent> events = entry.getValue();

            // Если соединение активно, не удаляем события для этого агента
            if (isSinkActive(subscriptions.get(agentId))) {
                return false;
            }

            events.removeIf(event -> event.isExpired(1));
            return events.isEmpty();
        });

        log.info("cleanup, after - {}", pendingEvents.size());
        pendingEvents.forEach((key, value) -> log.info("size IN - {}; size - {}", key, value.size()));
    }

    private void sendPendingEvents(String agentId, FluxSink<ServerSentEvent<Object>> sink) {
        Queue<PendingEvent> events = pendingEvents.get(agentId);
        List<PendingEvent> eventsToRemove = new ArrayList<>();
        if (events != null && !events.isEmpty()) {
            for (PendingEvent event : events) {
                if (event.isExpired(1)) {
                    eventsToRemove.add(event);
                } else if (isSinkActive(sink)) {
                    try {
                        sink.next(ServerSentEvent.builder()
                                .event(event.eventName())
                                .data(event.data())
                                .build());
                        eventsToRemove.add(event);
                    } catch (Exception e) {
                        log.info("EXCEPTIOOOOOOOON");
                    }
                }
            }
            events.removeAll(eventsToRemove);
            if (events.isEmpty()) {
                pendingEvents.remove(agentId);
            }
        }
    }

    private void addPendingEvent(String agentId, String eventName, Object data, Instant instant) {
        log.info("addPendingEvent, before - {}", pendingEvents.size());
        pendingEvents.forEach((key, value) -> log.info("size IN - {}; size - {}", key, value.size()));

        pendingEvents.computeIfAbsent(agentId, k -> new ConcurrentLinkedQueue<>())
                .offer(new PendingEvent(eventName, data, instant));

        log.info("addPendingEvent, after - {}", pendingEvents.size());
        pendingEvents.forEach((key, value) -> log.info("size IN - {}; size - {}", key, value.size()));
    }

}
