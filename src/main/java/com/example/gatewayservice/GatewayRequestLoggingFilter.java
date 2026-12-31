package com.example.gatewayservice;

import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class GatewayRequestLoggingFilter implements WebFilter {

	public static final String REQUEST_ID_HEADER = "X-Request-Id";

	private static final Logger logger = LoggerFactory.getLogger(GatewayRequestLoggingFilter.class);

	@Override
	public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
		String requestId = UUID.randomUUID().toString();
		ServerHttpRequest request = exchange.getRequest()
				.mutate()
				.headers(headers -> headers.set(REQUEST_ID_HEADER, requestId))
				.build();
		ServerWebExchange forwardedExchange = exchange.mutate().request(request).build();
		forwardedExchange.getResponse().getHeaders().set(REQUEST_ID_HEADER, requestId);
		String clientIp = ClientIpResolver.resolve(forwardedExchange);

		return chain.filter(forwardedExchange)
				.doOnError(exception -> logger.error(
						"Gateway request failed: requestId={} clientIp={} method={} path={} exceptionType={}",
						requestId,
						clientIp,
						request.getMethod(),
						request.getURI().getPath(),
						exception.getClass().getName(),
						exception))
				.doFinally(signal -> {
					Route route = forwardedExchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
					String routeId = route == null ? "unmatched" : route.getId();
					Integer status = forwardedExchange.getResponse().getStatusCode() == null
							? null
							: forwardedExchange.getResponse().getStatusCode().value();
					boolean redisRateLimiterApplied = forwardedExchange.getResponse()
							.getHeaders()
							.containsKey("X-RateLimit-Replenish-Rate");
					String rateLimitStrategy = forwardedExchange.getResponse()
							.getHeaders()
							.getFirst("X-RateLimit-Strategy");
					boolean rateLimiterApplied = redisRateLimiterApplied || rateLimitStrategy != null;
					boolean rateLimited = rateLimiterApplied && Integer.valueOf(429).equals(status);
					if (rateLimitStrategy == null && redisRateLimiterApplied) {
						rateLimitStrategy = "REDIS_TOKEN_BUCKET";
					}
					String redisKeys = redisRateLimiterApplied
							? redisKeys(routeId, clientIp)
							: "not-used";
					logger.info(
							"Gateway request: requestId={} clientIp={} method={} path={} routeId={} status={} rateLimitStrategy={} rateLimited={} redisKeys={}",
							requestId,
							clientIp,
							request.getMethod(),
							request.getURI().getPath(),
							routeId,
							status == null ? "unknown" : status,
							rateLimitStrategy == null ? "not-used" : rateLimitStrategy,
							rateLimited,
							redisKeys);
				});
	}

	private String redisKeys(String routeId, String rateLimitId) {
		String keyPrefix = "request_rate_limiter.{" + routeId + "." + rateLimitId + "}.";
		return keyPrefix + "tokens," + keyPrefix + "timestamp";
	}
}
