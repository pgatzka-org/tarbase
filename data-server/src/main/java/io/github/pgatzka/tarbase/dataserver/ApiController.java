package io.github.pgatzka.tarbase.dataserver;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class ApiController {
    private final DataReader reader;
    public ApiController(DataReader reader) { this.reader = reader; }

    @GetMapping("/meta")
    public ResponseEntity<byte[]> meta() { return json(reader.meta()); }

    @GetMapping("/status")
    public ResponseEntity<byte[]> status() { return json(reader.list("_", "status", "en", 0, 0)); }

    @GetMapping("/{mode}/{resource}")
    public ResponseEntity<byte[]> list(@PathVariable String mode, @PathVariable String resource,
            @RequestParam(defaultValue = "en") String lang, @RequestParam(defaultValue = "0") long offset,
            @RequestParam(defaultValue = "0") long limit) {
        if (!reader.known("modes", mode)) return ResponseEntity.notFound().build();
        if (!reader.known("langs", lang) || offset < 0 || limit < 0) return ResponseEntity.badRequest().build();
        return json(reader.list(mode, resource, lang, offset, limit));
    }

    @GetMapping("/{mode}/{resource}/{id}")
    public ResponseEntity<byte[]> one(@PathVariable String mode, @PathVariable String resource, @PathVariable String id,
            @RequestParam(defaultValue = "en") String lang) {
        if (!reader.known("modes", mode)) return ResponseEntity.notFound().build();
        if (!reader.known("langs", lang)) return ResponseEntity.badRequest().build();
        return json(reader.entity(mode, resource, id, lang));
    }

    @GetMapping("/{mode}/items/{id}/price-history")
    public ResponseEntity<byte[]> prices(@PathVariable String mode, @PathVariable String id) {
        if (!reader.known("modes", mode)) return ResponseEntity.notFound().build();
        return json(reader.priceHistory(mode, id));
    }

    private static ResponseEntity<byte[]> json(byte[] body) {
        return body == null ? ResponseEntity.notFound().build() : ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(body);
    }
}
