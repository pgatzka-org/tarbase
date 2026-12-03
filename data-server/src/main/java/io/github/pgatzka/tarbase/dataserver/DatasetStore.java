package io.github.pgatzka.tarbase.dataserver;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** Ingest: upstream file -> marked entities in Redis, switched atomically by version. */
@Component
public class DatasetStore {
    private static final Logger log = LoggerFactory.getLogger(DatasetStore.class);
    static final String T = "$t";
    static final Set<String> SECTIONED = Set.of("items", "maps", "tasks");
    static final Duration OLD_VERSION_TTL = Duration.ofMinutes(10);

    public enum Outcome { UNCHANGED, UPDATED, NOT_FOUND }
    public record Stat(String path, Outcome outcome, int httpStatus, long bytes, int marked, long fetchMs, long parseMs, long writeMs) {}

    final StringRedisTemplate redis;
    final JsonMapper mapper;
    final UpstreamClient upstream;

    public DatasetStore(StringRedisTemplate redis, JsonMapper mapper, UpstreamClient upstream) {
        this.redis = redis; this.mapper = mapper; this.upstream = upstream;
    }

    static String scope(String mode) { return mode == null ? "_" : mode; }
    static String metaKey(String scope, String name) { return "tk:meta:" + scope + ":" + name; }

    public Stat ingestDataset(String mode, String ds) {
        String scope = scope(mode), path = (mode == null ? "" : "/" + mode) + "/" + ds;
        String metaKey = metaKey(scope, ds);
        String etag = (String) redis.opsForHash().get(metaKey, "etag");
        long t0 = System.nanoTime();
        UpstreamClient.Result r = mode == null ? upstream.fetch(etag, "/{file}", ds) : upstream.fetch(etag, "/{mode}/{file}", mode, ds);
        long t1 = System.nanoTime();
        if (r.status() == 304) {
            redis.opsForHash().put(metaKey, "checkedAt", Instant.now().toString());
            return new Stat(path, Outcome.UNCHANGED, 304, 0, 0, ms(t0, t1), 0, 0);
        }
        if (r.status() != 200) return new Stat(path, Outcome.NOT_FOUND, r.status(), 0, 0, ms(t0, t1), 0, 0);

        JsonNode root = mapper.readTree(r.body());
        int marked = mark(root);
        Map<String, Object> resources = split(ds, root.get("data"));
        long t2 = System.nanoTime();

        String version = version(r.etag());
        String base = "tk:d:" + scope + ":" + ds + ":" + version + ":";
        List<String> newKeys = new ArrayList<>();
        Map<String, String> registry = new LinkedHashMap<>();
        redis.executePipelined((RedisCallback<Object>) conn -> {
            for (var e : resources.entrySet()) {
                String key = base + e.getKey();
                byte[] k = b(key);
                conn.keyCommands().del(k);
                if (e.getValue() instanceof Map<?, ?> m) {
                    byte[] idsKey = b(key + ":ids");
                    conn.keyCommands().del(idsKey);
                    Map<byte[], byte[]> chunk = new LinkedHashMap<>();
                    List<byte[]> ids = new ArrayList<>();
                    for (var en : m.entrySet()) {
                        chunk.put(b((String) en.getKey()), mapper.writeValueAsBytes(en.getValue()));
                        ids.add(b((String) en.getKey()));
                        if (chunk.size() == 200) { conn.hashCommands().hMSet(k, chunk); chunk = new LinkedHashMap<>(); }
                    }
                    if (!chunk.isEmpty()) conn.hashCommands().hMSet(k, chunk);
                    for (int i = 0; i < ids.size(); i += 1000)
                        conn.listCommands().rPush(idsKey, ids.subList(i, Math.min(ids.size(), i + 1000)).toArray(byte[][]::new));
                    newKeys.add(key); newKeys.add(key + ":ids");
                    registry.put(e.getKey(), ds + "|MAP");
                } else {
                    conn.stringCommands().set(k, mapper.writeValueAsBytes(e.getValue()));
                    newKeys.add(key);
                    registry.put(e.getKey(), ds + "|SINGLE");
                }
            }
            return null;
        });
        switchVersion(metaKey, version, r, newKeys);
        redis.opsForHash().putAll("tk:res:" + scope, registry);
        long t3 = System.nanoTime();
        return new Stat(path, Outcome.UPDATED, 200, r.body().length, marked, ms(t0, t1), ms(t1, t2), ms(t2, t3));
    }

    public Stat ingestTranslation(String mode, String ds, String lang) {
        String scope = scope(mode), name = ds + "_" + lang, path = "/" + mode + "/" + name;
        String metaKey = metaKey(scope, name);
        String etag = (String) redis.opsForHash().get(metaKey, "etag");
        long t0 = System.nanoTime();
        UpstreamClient.Result r = upstream.fetch(etag, "/{mode}/{file}", mode, name);
        long t1 = System.nanoTime();
        if (r.status() == 304) {
            redis.opsForHash().put(metaKey, "checkedAt", Instant.now().toString());
            return new Stat(path, Outcome.UNCHANGED, 304, 0, 0, ms(t0, t1), 0, 0);
        }
        if (r.status() != 200) return new Stat(path, Outcome.NOT_FOUND, r.status(), 0, 0, ms(t0, t1), 0, 0);
        JsonNode data = mapper.readTree(r.body()).get("data");
        long t2 = System.nanoTime();
        String version = version(r.etag());
        String key = "tk:t:" + scope + ":" + ds + ":" + lang + ":" + version;
        redis.executePipelined((RedisCallback<Object>) conn -> {
            byte[] k = b(key);
            conn.keyCommands().del(k);
            Map<byte[], byte[]> chunk = new LinkedHashMap<>();
            for (var en : data.properties()) {
                chunk.put(b(en.getKey()), b(en.getValue().asString()));
                if (chunk.size() == 500) { conn.hashCommands().hMSet(k, chunk); chunk = new LinkedHashMap<>(); }
            }
            if (!chunk.isEmpty()) conn.hashCommands().hMSet(k, chunk);
            return null;
        });
        switchVersion(metaKey, version, r, List.of(key));
        long t3 = System.nanoTime();
        return new Stat(path, Outcome.UPDATED, 200, r.body().length, 0, ms(t0, t1), ms(t1, t2), ms(t2, t3));
    }

    /** Replace every string matched by a declared translation path with {"$t": key}. */
    int mark(JsonNode root) {
        JsonNode tr = root.get("translations");
        if (tr == null || !tr.isArray()) return 0;
        int n = 0;
        for (JsonNode p : tr) {
            TranslationPath path;
            try { path = TranslationPath.compile(p.asString()); }
            catch (IllegalArgumentException e) { log.warn("skipping unsupported translation path {}", p.asString()); continue; }
            for (TranslationPath.Match m : path.find(root)) {
                JsonNode v = m.value();
                if (v != null && v.isString()) {
                    ObjectNode w = mapper.createObjectNode();
                    w.put(T, v.asString());
                    m.replace(w);
                    n++;
                }
            }
        }
        return n;
    }

    /** resource name -> LinkedHashMap id->node (MAP) or JsonNode (SINGLE). */
    Map<String, Object> split(String ds, JsonNode data) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (SECTIONED.contains(ds)) for (var e : data.properties()) out.put(e.getKey(), classify(e.getValue()));
        else out.put(ds, classify(data));
        return out;
    }

    static Object classify(JsonNode n) {
        if (n.isObject() && !n.isEmpty()) {
            boolean all = true;
            for (JsonNode v : n) if (!v.isObject()) { all = false; break; }
            if (all) { Map<String, JsonNode> m = new LinkedHashMap<>(); for (var e : n.properties()) m.put(e.getKey(), e.getValue()); return m; }
        } else if (n.isArray() && !n.isEmpty()) {
            Map<String, JsonNode> m = new LinkedHashMap<>();
            for (JsonNode v : n) {
                if (!v.isObject() || !v.path("id").isString() || m.put(v.get("id").asString(), v) != null) return n;
            }
            return m;
        }
        return n;
    }

    private void switchVersion(String metaKey, String version, UpstreamClient.Result r, List<String> newKeys) {
        String oldKeys = (String) redis.opsForHash().get(metaKey, "keys");
        String oldVersion = (String) redis.opsForHash().get(metaKey, "version");
        Map<String, String> meta = new LinkedHashMap<>();
        meta.put("etag", r.etag());
        meta.put("lastModified", String.valueOf(r.lastModified()));
        meta.put("version", version);
        meta.put("bytes", String.valueOf(r.body().length));
        meta.put("fetchedAt", Instant.now().toString());
        meta.put("checkedAt", Instant.now().toString());
        meta.put("keys", String.join(",", newKeys));
        redis.opsForHash().putAll(metaKey, meta); // single HSET = atomic switch
        if (oldKeys != null && !version.equals(oldVersion))
            for (String k : oldKeys.split(",")) if (!newKeys.contains(k)) redis.expire(k, OLD_VERSION_TTL);
    }

    static String version(String etag) {
        String s = etag == null ? Long.toHexString(System.nanoTime()) : etag.replace("W/", "").replace("\"", "");
        return s.length() > 12 ? s.substring(0, 12) : s;
    }
    static byte[] b(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    static long ms(long a, long b) { return (b - a) / 1_000_000; }
}
