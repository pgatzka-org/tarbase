package io.github.pgatzka.tarbase.dataserver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class TranslationPathTest {
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final JsonNode doc = mapper.readTree("""
            {"data":{"items":{"a":{"name":"a Name","properties":{"zones":["z1","z2"]},"deep":{"x":{"bodyParts":["head"]}}},
                              "b":{"name":"b Name","start":[{"n":"s"}],"finish":[{"n":"f"}]}},
                     "list":[{"name":"l0"},{"name":"l1"}]}}
            """);

    private List<String> pointers(String path) {
        return TranslationPath.compile(path).find(doc).stream().map(TranslationPath.Match::pointer).sorted().toList();
    }

    @Test void childAndWildcard() { assertThat(pointers("$.data.items.*.name")).containsExactly("/data/items/a/name", "/data/items/b/name"); }
    @Test void arrayWildcard() { assertThat(pointers("$.data.items.*.properties.zones[*]")).containsExactly("/data/items/a/properties/zones/0", "/data/items/a/properties/zones/1"); }
    @Test void dotWildcardOnArray() { assertThat(pointers("$.data.list.*.name")).containsExactly("/data/list/0/name", "/data/list/1/name"); }
    @Test void recursiveDescent() { assertThat(pointers("$.data.items.*..bodyParts[*]")).containsExactly("/data/items/a/deep/x/bodyParts/0"); }
    @Test void union() { assertThat(pointers("$.data.items.*['start','finish'][*].n")).containsExactly("/data/items/b/finish/0/n", "/data/items/b/start/0/n"); }
    @Test void noMatchIsEmpty() { assertThat(pointers("$.data.story.*.name")).isEmpty(); }
    @Test void unsupportedSyntaxIsRejected() { assertThatThrownBy(() -> TranslationPath.compile("$.data[?(@.x)]")).isInstanceOf(IllegalArgumentException.class); }
}
