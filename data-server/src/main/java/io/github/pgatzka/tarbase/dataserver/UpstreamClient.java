package io.github.pgatzka.tarbase.dataserver;

import java.net.http.HttpClient;
import java.time.Duration;

import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class UpstreamClient {
    public record Result(int status, byte[] body, String etag, String lastModified, String contentEncoding) {}

    private final RestClient client;

    public UpstreamClient(RestClient.Builder builder, @org.springframework.beans.factory.annotation.Value("${tarbase.upstream.base-url:https://json.tarkov.dev}") String baseUrl) {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        JdkClientHttpRequestFactory f = new JdkClientHttpRequestFactory(http);
        f.setReadTimeout(Duration.ofSeconds(60));
        f.enableCompression(true);
        this.client = builder.baseUrl(baseUrl).requestFactory(f)
                .defaultHeader(HttpHeaders.USER_AGENT, "tarbase-data-server/0.1.0")
                .build();
    }

    public Result fetch(String etag, String template, Object... vars) {
        return client.get().uri(template, vars)
                .headers(h -> { if (etag != null) h.setIfNoneMatch(etag); })
                .exchange((req, res) -> {
                    int sc = res.getStatusCode().value();
                    byte[] body = sc == 200 ? res.getBody().readAllBytes() : null;
                    return new Result(sc, body, res.getHeaders().getETag(), res.getHeaders().getFirst(HttpHeaders.LAST_MODIFIED),
                            res.getHeaders().getFirst(HttpHeaders.CONTENT_ENCODING));
                });
    }
}
