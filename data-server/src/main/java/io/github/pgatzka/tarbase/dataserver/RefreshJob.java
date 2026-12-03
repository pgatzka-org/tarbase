package io.github.pgatzka.tarbase.dataserver;

import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import tools.jackson.databind.JsonNode;

@Component
@ConditionalOnProperty(name = "tarbase.refresh.enabled", havingValue = "true")
public class RefreshJob {
    private static final Logger log = LoggerFactory.getLogger(RefreshJob.class);
    private final DatasetStore store;
    private long runs;
    public RefreshJob(DatasetStore store) { this.store = store; }

    /** fixedDelay: next run starts N ms after the previous one finished -> runs can never overlap */
    @Scheduled(initialDelayString = "${tarbase.refresh.initial-delay-ms:0}", fixedDelayString = "${tarbase.refresh.delay-ms:300000}")
    public void refresh() {
        long start = System.nanoTime();
        int updated = 0, unchanged = 0, failed = 0;
        boolean fullTranslationCheck = runs++ % 12 == 0; // every 12th run (hourly at 5 min)
        try {
            JsonNode cat = store.mapper.readTree(store.upstream.fetch(null, "/endpoints").body()).get("data");
            List<String> modes = new ArrayList<>(), langs = new ArrayList<>();
            cat.get("gameModes").forEach(n -> modes.add(n.asString()));
            cat.get("languages").forEach(n -> langs.add(n.asString()));
            store.redis.opsForHash().putAll("tk:catalog", java.util.Map.of("modes", String.join(",", modes), "langs", String.join(",", langs)));
            for (JsonNode ep : cat.get("endpoints")) {
                String path = ep.get("path").asString();
                if (path.contains("{{itemId}}")) continue;
                String ds = path.substring(path.lastIndexOf('/') + 1);
                boolean tr = ep.get("translations").asBoolean();
                List<String> ms = path.contains("{{gameMode}}") ? modes : path.startsWith("/pvp-season/") ? List.of("pvp-season") : java.util.Collections.singletonList(null);
                for (String m : ms) {
                    try {
                        DatasetStore.Stat s = store.ingestDataset(m, ds);
                        if (s.outcome() == DatasetStore.Outcome.UPDATED) updated++; else if (s.outcome() == DatasetStore.Outcome.UNCHANGED) unchanged++; else failed++;
                        if (tr && (fullTranslationCheck || s.outcome() == DatasetStore.Outcome.UPDATED))
                            for (String l : langs) {
                                DatasetStore.Stat t = store.ingestTranslation(m, ds, l);
                                if (t.outcome() == DatasetStore.Outcome.UPDATED) updated++; else if (t.outcome() == DatasetStore.Outcome.UNCHANGED) unchanged++; else failed++;
                            }
                    } catch (RuntimeException e) {
                        failed++;
                        log.warn("refresh of {}/{} failed, keeping previous version: {}", m, ds, e.toString());
                    }
                }
            }
        } catch (RuntimeException e) {
            log.warn("refresh aborted, keeping previous data: {}", e.toString());
        }
        log.info("REFRESH run={} fullTranslationCheck={} updated={} unchanged={} failed={} ms={}", runs, fullTranslationCheck, updated, unchanged, failed, DatasetStore.ms(start, System.nanoTime()));
    }
}
