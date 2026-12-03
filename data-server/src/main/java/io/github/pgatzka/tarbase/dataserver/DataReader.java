package io.github.pgatzka.tarbase.dataserver;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.databind.node.StringNode;

@Component
public class DataReader {
    public record Ref(String ds, boolean map, String dataVersion, String dataKey, String transKey) {}

    final StringRedisTemplate redis;
    final JsonMapper mapper;
    /** short-lived in-memory layer for hot responses; key contains versions, so a refresh never serves stale bytes */
    final Cache<String, byte[]> hot = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofSeconds(60))
            .maximumWeight(256L * 1024 * 1024).weigher((String k, byte[] v) -> v.length + k.length())
            .recordStats().build();

    /** version pointers are looked up in Redis at most every 2 s per (scope, resource, lang) */
    final Cache<String, java.util.Optional<Ref>> refs = Caffeine.newBuilder().expireAfterWrite(Duration.ofSeconds(2)).maximumSize(10_000).build();
    final UpstreamClient upstream;

    public DataReader(StringRedisTemplate redis, JsonMapper mapper, UpstreamClient upstream) { this.redis = redis; this.mapper = mapper; this.upstream = upstream; }

    public Ref ref(String scope, String resource, String lang) {
        return refs.get(scope + "|" + resource + "|" + lang, k -> java.util.Optional.ofNullable(loadRef(scope, resource, lang))).orElse(null);
    }

    /** catalog (game modes, languages) as stored by the refresher; cached 60 s */
    final Cache<String, java.util.Set<String>> catalog = Caffeine.newBuilder().expireAfterWrite(Duration.ofSeconds(60)).build();

    public boolean known(String field, String value) {
        java.util.Set<String> set = catalog.get(field, f -> {
            String v = (String) redis.opsForHash().get("tk:catalog", f);
            return v == null ? java.util.Set.of() : java.util.Set.of(v.split(","));
        });
        return set.contains(value);
    }

    /** freshness of every upstream file: etag, lastModified, fetchedAt, checkedAt */
    public byte[] meta() {
        ObjectNode out = mapper.createObjectNode();
        try (var cursor = redis.scan(org.springframework.data.redis.core.ScanOptions.scanOptions().match("tk:meta:*").count(1000).build())) {
            java.util.List<String> keys = new ArrayList<>();
            cursor.forEachRemaining(keys::add);
            java.util.Collections.sort(keys);
            for (String k : keys) {
                ObjectNode m = out.putObject(k.substring("tk:meta:".length()).replace(':', '/'));
                for (String f : List.of("lastModified", "fetchedAt", "checkedAt", "version", "bytes"))
                    m.put(f, (String) redis.opsForHash().get(k, f));
            }
        }
        return mapper.writeValueAsBytes(out);
    }

    static final Duration PRICE_FRESH = Duration.ofMinutes(30), PRICE_KEEP = Duration.ofHours(24), PRICE_NEGATIVE = Duration.ofMinutes(10);

    /** lazy price history: fetched on first request, revalidated with ETag after PRICE_FRESH */
    public byte[] priceHistory(String mode, String itemId) {
        Ref items = ref(mode, "items", "en");
        if (items == null || !Boolean.TRUE.equals(redis.opsForHash().hasKey(items.dataKey(), itemId))) return null; // never forward unknown ids upstream
        String key = "tk:p:" + mode + ":" + itemId;
        byte[] cached = hot.getIfPresent(key);
        if (cached != null) return cached;
        String body = redis.opsForValue().get(key);
        boolean fresh = Boolean.TRUE.equals(redis.hasKey(key + ":fresh"));
        if (body == null || !fresh) {
            if (Boolean.TRUE.equals(redis.hasKey(key + ":404"))) return null;
            String etag = body == null ? null : redis.opsForValue().get(key + ":etag");
            try {
                UpstreamClient.Result r = upstream.fetch(etag, "/{mode}/prices/{id}", mode, itemId);
                if (r.status() == 200) {
                    body = new String(r.body(), java.nio.charset.StandardCharsets.UTF_8);
                    redis.opsForValue().set(key, body, PRICE_KEEP);
                    if (r.etag() != null) redis.opsForValue().set(key + ":etag", r.etag(), PRICE_KEEP);
                    redis.opsForValue().set(key + ":fresh", "1", PRICE_FRESH);
                } else if (r.status() == 304) {
                    redis.opsForValue().set(key + ":fresh", "1", PRICE_FRESH);
                } else if (r.status() == 404) {
                    redis.opsForValue().set(key + ":404", "1", PRICE_NEGATIVE);
                    return null;
                }
            } catch (RuntimeException e) {
                if (body == null) throw e; // nothing to serve; otherwise serve stale
            }
        }
        if (body == null) return null;
        byte[] out = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        hot.put(key, out);
        return out;
    }

    private Ref loadRef(String scope, String resource, String lang) {
        String reg = (String) redis.opsForHash().get("tk:res:" + scope, resource);
        if (reg == null) return null;
        String ds = reg.substring(0, reg.indexOf('|'));
        boolean map = reg.endsWith("|MAP");
        String dv = (String) redis.opsForHash().get(DatasetStore.metaKey(scope, ds), "version");
        if (dv == null) return null;
        String tv = (String) redis.opsForHash().get(DatasetStore.metaKey(scope, ds + "_" + lang), "version");
        String transKey = tv == null ? null : "tk:t:" + scope + ":" + ds + ":" + lang + ":" + tv;
        return new Ref(ds, map, dv + "/" + tv, "tk:d:" + scope + ":" + ds + ":" + dv + ":" + resource, transKey);
    }

    /** one entity, translated; null if unknown */
    public byte[] entity(String scope, String resource, String id, String lang) {
        Ref ref = ref(scope, resource, lang);
        if (ref == null || !ref.map()) return null;
        String ck = "e|" + scope + "|" + resource + "|" + id + "|" + lang + "|" + ref.dataVersion();
        byte[] cached = hot.getIfPresent(ck);
        if (cached != null) return cached;
        String json = (String) redis.opsForHash().get(ref.dataKey(), id);
        if (json == null) return null;
        JsonNode node = mapper.readTree(json);
        translate(List.of(node), ref.transKey());
        byte[] out = mapper.writeValueAsBytes(node);
        hot.put(ck, out);
        return out;
    }

    /** page of a collection (limit<=0: everything), or the single object of a SINGLE resource */
    public byte[] list(String scope, String resource, String lang, long offset, long limit) {
        Ref ref = ref(scope, resource, lang);
        if (ref == null) return null;
        String ck = "l|" + scope + "|" + resource + "|" + lang + "|" + offset + "|" + limit + "|" + ref.dataVersion();
        byte[] cached = hot.getIfPresent(ck);
        if (cached != null) return cached;
        ObjectNode env = mapper.createObjectNode();
        if (!ref.map()) {
            JsonNode node = mapper.readTree(redis.opsForValue().get(ref.dataKey()));
            translate(List.of(node), ref.transKey());
            env.set("data", node);
        } else {
            Long total = redis.opsForList().size(ref.dataKey() + ":ids");
            List<String> ids = redis.opsForList().range(ref.dataKey() + ":ids", offset, limit <= 0 ? -1 : offset + limit - 1);
            List<JsonNode> nodes = new ArrayList<>();
            if (ids != null && !ids.isEmpty()) {
                List<Object> raw = redis.opsForHash().multiGet(ref.dataKey(), new ArrayList<Object>(ids));
                for (Object o : raw) if (o != null) nodes.add(mapper.readTree((String) o));
            }
            translate(nodes, ref.transKey());
            ArrayNode arr = mapper.createArrayNode();
            nodes.forEach(arr::add);
            env.put("total", total == null ? 0 : total).put("offset", offset).put("count", nodes.size());
            env.set("data", arr);
        }
        byte[] out = mapper.writeValueAsBytes(env);
        hot.put(ck, out);
        return out;
    }

    /** replaces {"$t":key} wrappers; one HMGET for all keys of the batch */
    void translate(List<JsonNode> nodes, String transKey) {
        Set<String> keys = new LinkedHashSet<>();
        for (JsonNode n : nodes) collect(n, keys);
        if (keys.isEmpty()) return;
        List<Object> keyList = new ArrayList<>(keys);
        Map<String, String> tr = new java.util.HashMap<>();
        if (transKey != null) {
            List<Object> vals = redis.opsForHash().multiGet(transKey, keyList);
            for (int i = 0; i < keyList.size(); i++) if (vals.get(i) != null) tr.put((String) keyList.get(i), (String) vals.get(i));
        }
        for (JsonNode n : nodes) apply(n, tr);
    }

    private static void collect(JsonNode n, Set<String> keys) {
        if (n.isObject()) {
            if (n.size() == 1 && n.has(DatasetStore.T)) { keys.add(n.get(DatasetStore.T).asString()); return; }
            for (JsonNode c : n) collect(c, keys);
        } else if (n.isArray()) for (JsonNode c : n) collect(c, keys);
    }

    private static void apply(JsonNode n, Map<String, String> tr) {
        if (n instanceof ObjectNode o) {
            for (String name : new ArrayList<>(o.propertyNames())) {
                JsonNode c = o.get(name);
                if (isMarker(c)) { String k = c.get(DatasetStore.T).asString(); o.set(name, StringNode.valueOf(tr.getOrDefault(k, k))); }
                else apply(c, tr);
            }
        } else if (n instanceof ArrayNode a) {
            for (int i = 0; i < a.size(); i++) {
                JsonNode c = a.get(i);
                if (isMarker(c)) { String k = c.get(DatasetStore.T).asString(); a.set(i, StringNode.valueOf(tr.getOrDefault(k, k))); }
                else apply(c, tr);
            }
        }
    }

    private static boolean isMarker(JsonNode c) { return c.isObject() && c.size() == 1 && c.has(DatasetStore.T); }
}
