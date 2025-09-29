package ru.pachan.sse_webflux_java.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;
import ru.pachan.sse_webflux_java.service.ContactWebFluxService;

import java.time.Duration;

@Slf4j
@RequiredArgsConstructor
@CrossOrigin
@Controller
@RequestMapping("/sse")
public class SseWebFluxController {

    private final ContactWebFluxService contactWebFluxService;

    @PostMapping("/{connectionId}/disconnect")
    public void disconnect(@PathVariable String connectionId) {
        contactWebFluxService.removeSubscription(connectionId, false);
        log.info("Явное отключение: {}", connectionId);
    }

    @PostMapping()
    public void contactWebFlux(@RequestParam String connectionId, @RequestParam String message) {
        contactWebFluxService.sendContact(connectionId, "EVENT_NAME", message);
    }

    @GetMapping("/{connectionId}")
    public Flux<ServerSentEvent<Object>> contactSseWebFlux(@PathVariable String connectionId) {
        return Flux.<ServerSentEvent<Object>>create(sink -> {
                    contactWebFluxService.addSubscription(connectionId, sink);

                    sink.onDispose(() -> {
                        log.info("onDispose");
                        contactWebFluxService.removeSubscription(connectionId, true);
                    });

                    sink.next(ServerSentEvent.builder()
                            .event("start")
                            .comment("SSE Connected")
                            .build());

                })
                // Heartbeat каждые 20 секунд
                .mergeWith(Flux.interval(Duration.ofSeconds(200))
                        .map(tick -> ServerSentEvent.builder()
                                .event("heartbeat")
                                .data("ping")
                                .build()))
                .timeout(Duration.ofSeconds(300))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(2)));
    }

}
