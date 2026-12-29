package knowledge

import (
	"slices"
	"strings"
	"testing"
)

func TestInitialRebuildCheckExcludesDeletingDocuments(t *testing.T) {
	if !strings.Contains(initialRebuildCheckSQL, "status<>'DELETING'") {
		t.Fatalf("initialRebuildCheckSQL must exclude DELETING documents: %s", initialRebuildCheckSQL)
	}
}

func TestExtractSearchTermsChineseWithoutSpaces(t *testing.T) {
	terms := extractSearchTerms("消防水泵压力异常排查方法", maxLexicalSearchTerms)
	if len(terms) == 0 || len(terms) > maxLexicalSearchTerms {
		t.Fatalf("expected 1..%d terms, got %d: %v", maxLexicalSearchTerms, len(terms), terms)
	}
	for _, want := range []string{"消防", "水泵", "压力", "异常", "排查", "方法"} {
		if !slices.Contains(terms, want) {
			t.Fatalf("expected CJK bigram %q in %v", want, terms)
		}
	}

	// 较短中文短语同时生成 2 字与 3 字 n-gram。
	short := extractSearchTerms("烟感误报排查", maxLexicalSearchTerms)
	for _, want := range []string{"烟感", "误报", "排查", "烟感误", "误报排"} {
		if !slices.Contains(short, want) {
			t.Fatalf("expected CJK n-gram %q in %v", want, short)
		}
	}

	// 无空格的中英混排文本同时保留故障码与中文 n-gram。
	mixed := extractSearchTerms("E01消防水泵压力异常", maxLexicalSearchTerms)
	for _, want := range []string{"E01", "消防", "水泵", "压力", "异常"} {
		if !slices.Contains(mixed, want) {
			t.Fatalf("expected mixed token/n-gram %q in %v", want, mixed)
		}
	}

	// 词边界偏移（句首多 1 个单字介词）时仍能召回核心词项。
	shifted := extractSearchTerms("在消防水泵压力异常时", maxLexicalSearchTerms)
	for _, want := range []string{"消防", "水泵", "压力", "异常"} {
		if !slices.Contains(shifted, want) {
			t.Fatalf("expected shifted CJK bigram %q in %v", want, shifted)
		}
	}

	// 单字查询仍能回退返回该单字。
	single := extractSearchTerms("水", maxLexicalSearchTerms)
	if len(single) != 1 || single[0] != "水" {
		t.Fatalf("expected single char fallback, got %v", single)
	}
}
