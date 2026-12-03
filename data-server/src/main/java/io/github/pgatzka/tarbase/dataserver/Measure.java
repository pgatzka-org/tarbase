package io.github.pgatzka.tarbase.dataserver;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.stereotype.Component;


import tools.jackson.databind.JsonNode;

@Component
@ConditionalOnProperty("tarbase.verify.phase")
public class Measure implements ApplicationRunner {
    final DatasetStore store; final DataReader reader;
    @org.springframework.beans.factory.annotation.Value("${tarbase.verify.phase}") String phase;
    @org.springframework.beans.factory.annotation.Value("${tarbase.verify.dir:/tmp/tk/d2}") String dir;

    public Measure(DatasetStore store, DataReader reader) { this.store = store; this.reader = reader; }

    @Override public void run(ApplicationArguments args) throws Exception {
        for (String p : phase.split(",")) switch (p) {
            case "paths" -> paths();
            case "ingest" -> ingest();
            case "read" -> read();
            case "enc" -> {
                long s0 = System.nanoTime();
                UpstreamClient.Result r = store.upstream.fetch(null, "/{mode}/{file}", "regular", "items");
                System.out.println("ENC status=" + r.status() + " contentEncodingHeader=" + r.contentEncoding() + " bodyBytes=" + r.body().length + " ms=" + DatasetStore.ms(s0, System.nanoTime()) + " etag=" + r.etag());
            }
            default -> System.out.println("unknown phase " + p);
        }
    }

    void paths() throws Exception {
        JsonNode gt = store.mapper.readTree(Files.readAllBytes(Path.of("/tmp/tk/gt.json")));
        int ok = 0, bad = 0, jok = 0, jbad = 0, jerr = 0;
        for (var f : gt.properties()) {
            byte[] bytes = Files.readAllBytes(Path.of(dir, f.getKey() + ".json"));
            long a = System.nanoTime();
            JsonNode root = store.mapper.readTree(bytes);
            long parse = DatasetStore.ms(a, System.nanoTime());
            long lite = 0, jay = 0;
            for (var p : f.getValue().properties()) {
                int expCount = p.getValue().get("count").asInt(); String expHash = p.getValue().get("hash").asString();
                long s = System.nanoTime();
                List<TranslationPath.Match> ms = TranslationPath.compile(p.getKey()).find(root);
                lite += System.nanoTime() - s;
                List<String> lines = new ArrayList<>();
                for (var m : ms) { JsonNode v = m.value(); lines.add(m.pointer() + "=" + (v.isString() ? v.asString() : "<" + (v.isObject() || v.isArray() || v.isNull() ? "object" : v.isBoolean() ? "boolean" : "number") + ">")); }
                lines.sort(null);
                String hash = HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(String.join("\n", lines).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                boolean same = ms.size() == expCount && (hash.equals(expHash));
                if (same) ok++; else { bad++; System.out.println("PATHLITE MISMATCH " + f.getKey() + " " + p.getKey() + " got " + ms.size() + " exp " + expCount + " hashEq=" + hash.equals(expHash)); }
            }
            System.out.printf("PATHS %s bytes=%d jacksonParseMs=%d pathLiteMs=%d jaywayMs=%d%n", f.getKey(), bytes.length, parse, lite / 1_000_000, jay / 1_000_000);
        }
        System.out.printf("PATHS RESULT pathLite ok=%d mismatch=%d | jayway ok=%d mismatch=%d error=%d%n", ok, bad, jok, jbad, jerr);
    }

    void ingest() {
        JsonNode cat = store.mapper.readTree(store.upstream.fetch(null, "/endpoints").body()).get("data");
        List<String> modes = new ArrayList<>(), langs = new ArrayList<>();
        cat.get("gameModes").forEach(n -> modes.add(n.asString()));
        cat.get("languages").forEach(n -> langs.add(n.asString()));
        long start = System.nanoTime();
        int updated = 0, unchanged = 0, other = 0; long bytes = 0, fetch = 0, parse = 0, write = 0, marked = 0;
        List<DatasetStore.Stat> stats = new ArrayList<>();
        for (JsonNode ep : cat.get("endpoints")) {
            String path = ep.get("path").asString();
            if (path.contains("{{itemId}}")) continue;
            String ds = path.substring(path.lastIndexOf('/') + 1);
            boolean tr = ep.get("translations").asBoolean();
            List<String> ms = path.contains("{{gameMode}}") ? modes : path.startsWith("/pvp-season/") ? List.of("pvp-season") : java.util.Collections.singletonList(null);
            for (String m : ms) {
                stats.add(store.ingestDataset(m, ds));
                if (tr) for (String l : langs) stats.add(store.ingestTranslation(m, ds, l));
            }
        }
        for (DatasetStore.Stat s : stats) {
            switch (s.outcome()) { case UPDATED -> updated++; case UNCHANGED -> unchanged++; default -> { other++; System.out.println("INGEST OTHER " + s); } }
            bytes += s.bytes(); fetch += s.fetchMs(); parse += s.parseMs(); write += s.writeMs(); marked += s.marked();
            if (s.outcome() == DatasetStore.Outcome.UPDATED && !s.path().matches(".*_[a-z-]+$")) System.out.println("INGEST " + s);
        }
        System.out.printf("INGEST RESULT files=%d updated=%d unchanged=%d other=%d bytes=%d marked=%d totalMs=%d fetchMs=%d parseMs=%d writeMs=%d%n",
                stats.size(), updated, unchanged, other, bytes, marked, DatasetStore.ms(start, System.nanoTime()), fetch, parse, write);
        Properties info = store.redis.execute((RedisCallback<Properties>) c -> c.serverCommands().info("memory"));
        System.out.println("REDIS used_memory=" + info.getProperty("used_memory") + " used_memory_human=" + info.getProperty("used_memory_human")
                + " dbsize=" + store.redis.execute((RedisCallback<Long>) c -> c.serverCommands().dbSize()));
    }

    void read() {
        String id = "5447a9cd4bdc2dbd208b4567";
        for (String lang : List.of("en", "de", "ru")) {
            byte[] e = reader.entity("regular", "items", id, lang);
            JsonNode n = store.mapper.readTree(e);
            System.out.println("READ item " + lang + ": name=" + n.get("name").asString() + " shortName=" + n.get("shortName").asString()
                    + " slot0=" + n.get("properties").get("slots").get(0).get("name").asString() + " handbookCat0=" + n.get("handbookCategories").get(0).asString() + " bytes=" + e.length);
        }
        reader.hot.invalidateAll();
        // cold single-entity latency over many ids
        List<String> ids = store.redis.opsForList().range(reader.ref("regular", "items", "de").dataKey() + ":ids", 0, 999);
        long s = System.nanoTime();
        for (String i : ids) reader.entity("regular", "items", i, "de");
        long cold = System.nanoTime() - s;
        s = System.nanoTime();
        for (String i : ids) reader.entity("regular", "items", i, "de");
        long warm = System.nanoTime() - s;
        System.out.printf("READ single item: cold avg %.3f ms, hot(Caffeine) avg %.4f ms over %d ids%n", cold / 1e6 / ids.size(), warm / 1e6 / ids.size(), ids.size());
        for (String[] r : new String[][] {{"regular", "items"}, {"regular", "maps"}, {"regular", "tasks"}, {"regular", "barters"}, {"regular", "traders"}, {"regular", "hideout"}, {"regular", "fleaMarket"}, {"pvp-season", "season"}}) {
            reader.hot.invalidateAll();
            s = System.nanoTime();
            byte[] all = reader.list(r[0], r[1], "de", 0, 0);
            long c = System.nanoTime() - s;
            s = System.nanoTime();
            reader.list(r[0], r[1], "de", 0, 0);
            long h = System.nanoTime() - s;
            String txt = new String(all, java.nio.charset.StandardCharsets.UTF_8);
            System.out.printf("READ list %s/%s lang=de bytes=%d coldMs=%d hotMs=%.3f leftoverMarkers=%d%n", r[0], r[1], all.length, c / 1_000_000, h / 1e6, count(txt, "\"$t\""));
        }
        reader.hot.invalidateAll();
        s = System.nanoTime();
        byte[] page = reader.list("regular", "items", "de", 100, 50);
        System.out.printf("READ page items offset=100 limit=50 bytes=%d coldMs=%d%n", page.length, (System.nanoTime() - s) / 1_000_000);
        System.out.println("READ unknown id -> " + reader.entity("regular", "items", "nope", "en") + ", unknown resource -> " + reader.list("regular", "nope", "en", 0, 0));
    }

    static int count(String s, String sub) { int n = 0, i = 0; while ((i = s.indexOf(sub, i)) >= 0) { n++; i += sub.length(); } return n; }
}
