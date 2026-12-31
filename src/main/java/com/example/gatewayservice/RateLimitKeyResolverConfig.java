package com.example.gatewayservice;

import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Mono;

@Configuration
public class RateLimitKeyResolverConfig {

	@Bean
	KeyResolver remoteAddressKeyResolver() {
		return exchange -> Mono.just(ClientIpResolver.resolve(exchange));
	}
}
