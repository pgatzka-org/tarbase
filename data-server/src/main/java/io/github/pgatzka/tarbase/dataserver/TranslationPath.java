package io.github.pgatzka.tarbase.dataserver;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Minimal JSONPath evaluator for the subset used in json.tarkov.dev "translations":
 * $  .name  .*  [*]  ..name  ['a','b']
 * Calls the visitor with (parent container, key or index) for every match.
 */
public final class TranslationPath {
    sealed interface Step permits Child, Wild, Union, Descend {}
    record Child(String name) implements Step {}
    record Wild() implements Step {}
    record Union(List<String> names) implements Step {}
    record Descend(String name) implements Step {}

    public record Match(JsonNode parent, Object key, String pointer) {
        public JsonNode value() { return key instanceof Integer i ? parent.get(i) : parent.get((String) key); }
        public void replace(JsonNode n) {
            if (key instanceof Integer i) ((ArrayNode) parent).set(i, n); else ((ObjectNode) parent).set((String) key, n);
        }
    }

    private final List<Step> steps;

    private TranslationPath(List<Step> steps) { this.steps = steps; }

    public static TranslationPath compile(String path) {
        if (!path.startsWith("$")) throw new IllegalArgumentException("path must start with $: " + path);
        List<Step> steps = new ArrayList<>();
        int i = 1, n = path.length();
        while (i < n) {
            char c = path.charAt(i);
            if (c == '.') {
                boolean deep = i + 1 < n && path.charAt(i + 1) == '.';
                i += deep ? 2 : 1;
                if (i < n && path.charAt(i) == '*' && !deep) { steps.add(new Wild()); i++; continue; }
                int s = i;
                while (i < n && path.charAt(i) != '.' && path.charAt(i) != '[') i++;
                String name = path.substring(s, i);
                if (name.isEmpty()) throw new IllegalArgumentException("unsupported path: " + path);
                steps.add(deep ? new Descend(name) : new Child(name));
            } else if (c == '[') {
                int e = path.indexOf(']', i);
                if (e < 0) throw new IllegalArgumentException("unsupported path: " + path);
                String inner = path.substring(i + 1, e).trim();
                if (inner.equals("*")) steps.add(new Wild());
                else {
                    List<String> names = new ArrayList<>();
                    for (String p : inner.split(",")) {
                        p = p.trim();
                        if (p.length() < 2 || p.charAt(0) != '\'' || p.charAt(p.length() - 1) != '\'')
                            throw new IllegalArgumentException("unsupported path: " + path);
                        names.add(p.substring(1, p.length() - 1));
                    }
                    steps.add(new Union(names));
                }
                i = e + 1;
            } else throw new IllegalArgumentException("unsupported path: " + path);
        }
        return new TranslationPath(steps);
    }

    public List<Match> find(JsonNode root) {
        List<Match> out = new ArrayList<>();
        walk(root, 0, "", (m, x) -> out.add(m), null, null);
        return out;
    }

    private void walk(JsonNode node, int idx, String ptr, BiConsumer<Match, Void> sink, JsonNode parent, Object key) {
        if (idx == steps.size()) { sink.accept(new Match(parent, key, ptr), null); return; }
        Step st = steps.get(idx);
        switch (st) {
            case Child ch -> { if (node.isObject() && node.has(ch.name())) walk(node.get(ch.name()), idx + 1, ptr + "/" + esc(ch.name()), sink, node, ch.name()); }
            case Union u -> { if (node.isObject()) for (String nm : u.names()) if (node.has(nm)) walk(node.get(nm), idx + 1, ptr + "/" + esc(nm), sink, node, nm); }
            case Wild w -> {
                if (node.isObject()) for (String nm : new ArrayList<>(node.propertyNames())) walk(node.get(nm), idx + 1, ptr + "/" + esc(nm), sink, node, nm);
                else if (node.isArray()) for (int i = 0; i < node.size(); i++) walk(node.get(i), idx + 1, ptr + "/" + i, sink, node, i);
            }
            case Descend d -> descend(node, d.name(), idx, ptr, sink);
        }
    }

    private void descend(JsonNode node, String name, int idx, String ptr, BiConsumer<Match, Void> sink) {
        if (node.isObject()) {
            if (node.has(name)) walk(node.get(name), idx + 1, ptr + "/" + esc(name), sink, node, name);
            for (String nm : new ArrayList<>(node.propertyNames())) descend(node.get(nm), name, idx, ptr + "/" + esc(nm), sink);
        } else if (node.isArray()) {
            for (int i = 0; i < node.size(); i++) descend(node.get(i), name, idx, ptr + "/" + i, sink);
        }
    }

    private static String esc(String s) { return s.replace("~", "~0").replace("/", "~1"); }
}
