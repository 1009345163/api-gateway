package com.example.gatewayservice;

import java.net.InetSocketAddress;
import org.springframework.web.server.ServerWebExchange;

final class ClientIpResolver {

	private ClientIpResolver() {
	}

	static String resolve(ServerWebExchange exchange) {
		InetSocketAddress remoteAddress = exchange.getRequest().getRemoteAddress();
		if (remoteAddress == null) {
			return "unknown";
		}
		return remoteAddress.getAddress() == null
				? remoteAddress.getHostString()
				: remoteAddress.getAddress().getHostAddress();
	}
}
