package ru.pachan.sse_webflux_java.config;

import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Slf4j
@Component
public class MdcWebFilter implements WebFilter {

    private static final String REQUEST_UID_KEY = "requestUid";

    @NonNull
    @Override
    public Mono<Void> filter(@NonNull ServerWebExchange exchange, WebFilterChain chain) {
        String requestUid = UUID.randomUUID().toString();

        MDC.put(REQUEST_UID_KEY, requestUid);
        log.info("Mdc Web Filter");

        return chain.filter(exchange)
                .doFinally(signalType -> {
                    MDC.remove(REQUEST_UID_KEY);
                });
    }

}