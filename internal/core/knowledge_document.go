package core

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"io"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/cloudwego/eino-ext/components/document/transformer/splitter/markdown"
	"github.com/cloudwego/eino-ext/components/document/transformer/splitter/recursive"
	"github.com/cloudwego/eino/schema"
	"github.com/ledongthuc/pdf"
	"github.com/xuri/excelize/v2"
)

var markupTag = regexp.MustCompile(`<[^>]+>`)

func ExtractKnowledgeText(filename string, data []byte) (string, error) {
	ext := strings.ToLower(filepath.Ext(filename))
	switch ext {
	case ".pdf":
		r, err := pdf.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return "", fmt.Errorf("parse PDF: %w", err)
		}
		plain, err := r.GetPlainText()
		if err != nil {
			return "", fmt.Errorf("extract PDF text: %w", err)
		}
		b, err := io.ReadAll(io.LimitReader(plain, 64<<20))
		if err != nil {
			return "", err
		}
		return cleanPlainText(string(b)), nil
	case ".xlsx":
		return extractSpreadsheetXML(data)
	case ".docx", ".pptx", ".odt", ".odp", ".ods":
		return extractOfficeXML(data)
	case ".html", ".htm", ".xml":
		return cleanMarkupText(string(data)), nil
	default:
		if !utf8.Valid(data) {
			return "", fmt.Errorf("unsupported binary document %s", ext)
		}
		return cleanPlainText(string(data)), nil
	}
}

// SpreadsheetRows 使用 excelize/v2 读取 Excel（.xlsx）工作簿中的显示单元格值，
// 正确处理共享字符串、内联字符串和合并单元格并保持列对齐；
// 对于缺少工作簿元数据的极简仅含工作表的 OOXML 压缩包，回退为直接解析 xl/worksheets。
func SpreadsheetRows(data []byte) ([][]string, error) {
	f, err := excelize.OpenReader(bytes.NewReader(data))
	if err != nil {
		if rows, fbErr := minimalSpreadsheetRows(data); fbErr == nil {
			return rows, nil
		}
		return nil, fmt.Errorf("open spreadsheet: %w", err)
	}
	defer func() { _ = f.Close() }()

	var rows [][]string
	for _, sheet := range f.GetSheetList() {
		sheetRows, err := f.GetRows(sheet)
		if err != nil {
			return nil, fmt.Errorf("read spreadsheet sheet %s: %w", sheet, err)
		}
		for _, row := range sheetRows {
			if len(row) == 0 {
				continue
			}
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 {
		return nil, errors.New("spreadsheet contains no worksheet rows")
	}
	return rows, nil
}

func minimalSpreadsheetRows(data []byte) ([][]string, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	var shared []string
	var sheets []*zip.File
	for _, f := range zr.File {
		name := strings.ToLower(f.Name)
		switch {
		case name == "xl/sharedstrings.xml":
			r, err := f.Open()
			if err != nil {
				return nil, err
			}
			b, err := io.ReadAll(io.LimitReader(r, 32<<20))
			_ = r.Close()
			if err != nil {
				return nil, err
			}
			var sst struct {
				Items []struct {
					T string `xml:"t"`
					R []struct {
						T string `xml:"t"`
					} `xml:"r"`
				} `xml:"si"`
			}
			if err := xml.Unmarshal(b, &sst); err != nil {
				return nil, err
			}
			for _, item := range sst.Items {
				if item.T != "" {
					shared = append(shared, item.T)
				} else {
					var sb strings.Builder
					for _, run := range item.R {
						sb.WriteString(run.T)
					}
					shared = append(shared, sb.String())
				}
			}
		case strings.HasPrefix(name, "xl/worksheets/") && strings.HasSuffix(name, ".xml"):
			sheets = append(sheets, f)
		}
	}
	sort.Slice(sheets, func(i, j int) bool { return sheets[i].Name < sheets[j].Name })
	var rows [][]string
	for _, f := range sheets {
		r, err := f.Open()
		if err != nil {
			return nil, err
		}
		b, err := io.ReadAll(io.LimitReader(r, 32<<20))
		_ = r.Close()
		if err != nil {
			return nil, err
		}
		var ws struct {
			Rows []struct {
				Cells []struct {
					Ref string `xml:"r,attr"`
					T   string `xml:"t,attr"`
					V   string `xml:"v"`
					IS  struct {
						T string `xml:"t"`
					} `xml:"is"`
				} `xml:"c"`
			} `xml:"sheetData>row"`
		}
		if err := xml.Unmarshal(b, &ws); err != nil {
			return nil, err
		}
		for _, row := range ws.Rows {
			vals := make([]string, 0, len(row.Cells))
			for idx, c := range row.Cells {
				col := idx
				if refCol := colIndex(c.Ref); refCol >= 0 {
					col = refCol
				}
				for len(vals) <= col {
					vals = append(vals, "")
				}
				switch {
				case strings.EqualFold(c.T, "s"):
					if si, err := strconv.Atoi(strings.TrimSpace(c.V)); err == nil && si >= 0 && si < len(shared) {
						vals[col] = shared[si]
					}
				case strings.EqualFold(c.T, "inlineStr"):
					vals[col] = c.IS.T
				default:
					vals[col] = c.V
				}
			}
			if len(vals) > 0 {
				rows = append(rows, vals)
			}
		}
	}
	if len(rows) == 0 {
		return nil, errors.New("no rows")
	}
	return rows, nil
}

func colIndex(ref string) int {
	idx, found := 0, false
	for _, ch := range strings.TrimSpace(ref) {
		if ch < 'A' || ch > 'Z' {
			break
		}
		found = true
		idx = idx*26 + int(ch-'A'+1)
	}
	if !found {
		return -1
	}
	return idx - 1
}

func extractSpreadsheetXML(data []byte) (string, error) {
	rows, err := SpreadsheetRows(data)
	if err != nil {
		return "", err
	}
	var lines []string
	for _, row := range rows {
		values := make([]string, len(row))
		hasValue := false
		for index, value := range row {
			values[index] = strings.TrimSpace(value)
			if values[index] != "" {
				hasValue = true
			}
		}
		if hasValue {
			lines = append(lines, strings.TrimSpace(strings.Join(values, "\t")))
		}
	}
	text := strings.TrimSpace(strings.Join(lines, "\n"))
	if text == "" {
		return "", errors.New("document contains no extractable text")
	}
	return cleanPlainText(text), nil
}

func isExtractableOfficeXML(name string) bool {
	if !strings.HasSuffix(name, ".xml") {
		return false
	}
	if strings.HasPrefix(name, "word/") {
		return name == "word/document.xml" ||
			name == "word/footnotes.xml" ||
			strings.HasPrefix(name, "word/header") ||
			strings.HasPrefix(name, "word/footer")
	}
	return strings.HasPrefix(name, "ppt/slides/") || name == "content.xml"
}

func extractOfficeXML(data []byte) (string, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return "", fmt.Errorf("open office document: %w", err)
	}
	files := append([]*zip.File(nil), zr.File...)
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	var out strings.Builder
	for _, f := range files {
		name := strings.ToLower(f.Name)
		if !isExtractableOfficeXML(name) {
			continue
		}
		r, openErr := f.Open()
		if openErr != nil {
			return "", openErr
		}
		b, readErr := io.ReadAll(io.LimitReader(r, 32<<20))
		_ = r.Close()
		if readErr != nil {
			return "", readErr
		}
		out.WriteString(cleanMarkupText(string(b)))
		out.WriteByte('\n')
	}
	text := strings.TrimSpace(out.String())
	if text == "" {
		return "", fmt.Errorf("document contains no extractable text")
	}
	return text, nil
}

func cleanPlainText(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		lines[i] = strings.Join(strings.Fields(line), " ")
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

func cleanMarkupText(s string) string {
	s = strings.NewReplacer("</p>", "\n", "</w:p>", "\n", "</a:p>", "\n", "<br>", "\n", "<br/>", "\n").Replace(s)
	s = html.UnescapeString(markupTag.ReplaceAllString(s, " "))
	return cleanPlainText(s)
}

type KnowledgeTextChunk struct {
	Index          int
	StartChar      int
	EndChar        int
	CharacterCount int
	OverlapChars   int
	Text           string
}

// ChunkKnowledgeTextDetailed 使用 Eino 的 Markdown 标题切分器与递归字符切分器进行语义切分
// （默认每块 500 字符、重叠 80 字符以适配交叉编码重排模型）；当片段缺少自然分隔符时回退至
// 字符滑窗切分，并严格保留在去除首尾空白后的原文中的精确 rune 偏移量，以满足检查与持久化不变量。
func ChunkKnowledgeTextDetailed(text string, size, overlap int) []KnowledgeTextChunk {
	if size <= 0 {
		size = KnowledgeChunkSize
	}
	if overlap < 0 || overlap >= size {
		overlap = min(KnowledgeChunkOverlap, max(0, size/5))
	}
	trimmed := strings.TrimSpace(text)
	sourceRunes := []rune(trimmed)
	if len(sourceRunes) == 0 {
		return nil
	}
	if len(sourceRunes) <= size {
		return []KnowledgeTextChunk{{
			Index:          1,
			StartChar:      0,
			EndChar:        len(sourceRunes),
			CharacterCount: len(sourceRunes),
			OverlapChars:   0,
			Text:           trimmed,
		}}
	}

	rawSegments := splitWithEino(trimmed, size, overlap)
	if len(rawSegments) == 0 {
		return chunkByRuneWindow(sourceRunes, size, overlap)
	}

	// 按顺序对齐语义片段；若切分器改写或跳过了原文内容，则回退至窗口切分以保留全文。
	out := make([]KnowledgeTextChunk, 0, len(rawSegments))
	prevStart, prevEnd := -1, 0
	appendSegment := func(seg string) bool {
		needle := []rune(seg)
		// 重复段落在原文中可能出现多次，仅接受同时推进起止偏移、符合重叠窗口且最多跳过空白字符的匹配。
		first := max(prevStart+1, prevEnd-overlap, prevEnd+1-len(needle))
		for start := first; start+len(needle) <= len(sourceRunes); start++ {
			if start > prevEnd && !unicode.IsSpace(sourceRunes[start-1]) {
				break
			}
			end := start + len(needle)
			if slices.Equal(sourceRunes[start:end], needle) {
				out = append(out, KnowledgeTextChunk{
					Index: len(out) + 1, StartChar: start, EndChar: end,
					CharacterCount: len(needle), OverlapChars: max(0, prevEnd-start), Text: seg,
				})
				prevStart, prevEnd = start, end
				return true
			}
		}
		return false
	}
	for _, seg := range rawSegments {
		seg = strings.TrimSpace(seg)
		if seg == "" {
			continue
		}
		if utf8.RuneCountInString(seg) > size {
			for _, sub := range chunkByRuneWindow([]rune(seg), size, overlap) {
				if !appendSegment(sub.Text) {
					return chunkByRuneWindow(sourceRunes, size, overlap)
				}
			}
		} else if !appendSegment(seg) {
			return chunkByRuneWindow(sourceRunes, size, overlap)
		}
	}
	if prevEnd != len(sourceRunes) {
		return chunkByRuneWindow(sourceRunes, size, overlap)
	}
	return out
}

func splitWithEino(text string, size, overlap int) []string {
	ctx := context.Background()
	docs := []*schema.Document{{Content: text}}

	// 阶段 1：存在 Markdown 标题时按标题层级感知切分。
	if strings.Contains(text, "# ") || strings.Contains(text, "## ") {
		if mdSplitter, err := markdown.NewHeaderSplitter(ctx, &markdown.HeaderConfig{
			Headers: map[string]string{
				"#":    "h1",
				"##":   "h2",
				"###":  "h3",
				"####": "h4",
			},
			TrimHeaders: false,
		}); err == nil {
			if splitDocs, err := mdSplitter.Transform(ctx, docs); err == nil && len(splitDocs) > 0 {
				docs = splitDocs
			}
		}
	}

	// 阶段 2：按段落、表格行以及中英文标点进行递归语义切分。
	recSplitter, err := recursive.NewSplitter(ctx, &recursive.Config{
		ChunkSize:   size,
		OverlapSize: overlap,
		Separators:  []string{"\n\n", "\n", "。", "！", "？", "；", ".", "!", "?", " "},
		LenFunc:     utf8.RuneCountInString,
		KeepType:    recursive.KeepTypeEnd,
	})
	if err != nil {
		return nil
	}
	splitDocs, err := recSplitter.Transform(ctx, docs)
	if err != nil || len(splitDocs) == 0 {
		return nil
	}
	segments := make([]string, 0, len(splitDocs))
	for _, d := range splitDocs {
		if d != nil && strings.TrimSpace(d.Content) != "" {
			segments = append(segments, d.Content)
		}
	}
	return segments
}

func chunkByRuneWindow(r []rune, size, overlap int) []KnowledgeTextChunk {
	out := []KnowledgeTextChunk{}
	previousEnd := 0
	for start := 0; start < len(r); {
		rawEnd := start + size
		if rawEnd > len(r) {
			rawEnd = len(r)
		}
		contentStart, contentEnd := start, rawEnd
		for contentStart < contentEnd && unicode.IsSpace(r[contentStart]) {
			contentStart++
		}
		for contentEnd > contentStart && unicode.IsSpace(r[contentEnd-1]) {
			contentEnd--
		}
		if contentStart < contentEnd && contentEnd > previousEnd {
			out = append(out, KnowledgeTextChunk{
				Index:          len(out) + 1,
				StartChar:      contentStart,
				EndChar:        contentEnd,
				CharacterCount: contentEnd - contentStart,
				OverlapChars:   max(0, previousEnd-contentStart),
				Text:           string(r[contentStart:contentEnd]),
			})
			previousEnd = contentEnd
		}
		if rawEnd == len(r) {
			break
		}
		start = rawEnd - overlap
	}
	return out
}
