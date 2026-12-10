/*
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is designed to work with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have either included with
   the program or referenced in the documentation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

package shell

import (
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"
)

// benchHelpPages returns the overview and every page of .help bench.
func benchHelpPages() map[string]string {
	pages := map[string]string{".help bench": benchHelpOverview()}
	for _, topic := range benchHelpTopics {
		pages[".help bench "+topic.Name] = topic.Text
	}
	return pages
}

// The overview and every page fit a screen: a page that grows past it is
// to be cut or split, not to scroll.
func TestBenchHelpPages(t *testing.T) {
	for name, text := range benchHelpPages() {
		if !strings.HasPrefix(text, "\n") || !strings.HasSuffix(text, "\n") || strings.HasPrefix(text, "\n\n") ||
			strings.HasSuffix(text, "\n\n") {
			t.Errorf("%s: wants one empty line before its text and its last line ended", name)
		}
		lines := strings.Split(strings.Trim(text, "\n"), "\n")
		if len(lines) > benchHelpPageLines {
			t.Errorf("%s has %d lines, a page has at most %d", name, len(lines), benchHelpPageLines)
		}
		for i, line := range lines {
			if n := utf8.RuneCountInString(line); n > benchHelpPageWidth {
				t.Errorf("%s line %d has %d columns, a page has at most %d: %q", name, i+1, n, benchHelpPageWidth, line)
			}
			if strings.TrimRight(line, " \t") != line || strings.Contains(line, "\t") {
				t.Errorf("%s line %d ends in blanks or has a tab: %q", name, i+1, line)
			}
		}
	}
}

// Every page is in the overview, a word names one page only, and a page
// that a text points to exists.
func TestBenchHelpTopics(t *testing.T) {
	overview := benchHelpOverview()
	owner := map[string]string{}
	benchmarks := 0
	for _, topic := range benchHelpTopics {
		if topic.Name == "" || len(topic.Summary) == 0 || strings.TrimSpace(topic.Text) == "" {
			t.Errorf("page %q: no name, no summary or no text", topic.Name)
		}
		if topic.Benchmark {
			benchmarks++
		}
		if !strings.Contains(overview, ".help bench "+topic.Name+" ") {
			t.Errorf("the overview does not name .help bench %s", topic.Name)
		}
		for _, line := range topic.Summary {
			if !strings.Contains(overview, line) {
				t.Errorf("the overview lacks the summary line of %s: %q", topic.Name, line)
			}
		}
		for _, word := range append([]string{topic.Name}, topic.Aliases...) {
			if other, taken := owner[word]; taken {
				t.Errorf("%q names the pages %s and %s", word, other, topic.Name)
			}
			owner[word] = topic.Name
			for _, spelling := range []string{word, "." + word, strings.ToUpper(word), " " + word} {
				if got := findBenchHelpTopic(spelling); got == nil || got.Name != topic.Name {
					t.Errorf("%q does not find the page %s", spelling, topic.Name)
				}
			}
		}
	}
	if benchmarks != 7 {
		t.Errorf("%d pages on a benchmark, want 7 (rondis, sql, rdrs, ronsql, tpch, fanout, fs)", benchmarks)
	}
	if names := strings.Join(benchHelpTopicNames(), " "); names != "rondis sql rdrs ronsql tpch fanout fs phases cluster" {
		t.Errorf("the pages are %q", names)
	}
	if len(benchHelpCompletions()) != len(benchHelpTopics) {
		t.Errorf("%d completions for %d pages", len(benchHelpCompletions()), len(benchHelpTopics))
	}
	pointer := regexp.MustCompile(`\.help bench ([a-z_]+)`)
	for name, text := range benchHelpPages() {
		for _, m := range pointer.FindAllStringSubmatch(text, -1) {
			if findBenchHelpTopic(m[1]) == nil {
				t.Errorf("%s points to .help bench %s, which is no page", name, m[1])
			}
		}
	}
	for _, word := range []string{"", "bench", "internal", "nosuch", "tpch q5"} {
		if got := findBenchHelpTopic(word); got != nil {
			t.Errorf("%q finds the page %s", word, got.Name)
		}
	}
}

// .help bench prints the overview, .help bench <word> the page the word
// names, and a word that names none is an error that lists the pages.
func TestBenchHelpText(t *testing.T) {
	if text, err := benchHelpText(nil); err != nil || text != benchHelpOverview() {
		t.Errorf(".help bench: error %v, or not the overview", err)
	}
	for word, page := range map[string]string{
		"tpch": "tpch", ".bench_tpch": "tpch", "RONSQL": "ronsql", "bench_sql": "sql",
		"fs_hw": "fs", "phases": "phases", "mtr": "cluster", "skew": "fanout",
	} {
		text, err := benchHelpText([]string{word})
		if err != nil || text != findBenchHelpTopic(page).Text {
			t.Errorf(".help bench %s: error %v, or not the page %s", word, err, page)
		}
	}
	const pages = "rondis, sql, rdrs, ronsql, tpch, fanout, fs, phases, cluster"
	if _, err := benchHelpText([]string{"nosuch"}); err == nil || !strings.Contains(err.Error(), pages) ||
		!strings.Contains(err.Error(), `"nosuch"`) {
		t.Errorf(".help bench nosuch: error %v, want one that names the word and the pages", err)
	}
	if _, err := benchHelpText([]string{"tpch", "q5"}); err == nil ||
		!strings.Contains(err.Error(), "usage: .help bench [rondis | sql") {
		t.Errorf(".help bench tpch q5: error %v, want the usage", err)
	}
	// through the shell's dispatch: the error reaches the caller, nothing
	// is printed
	s := &Shell{}
	for _, line := range []string{".help bench nosuch", ".help benchmarks nosuch", ".HELP bench nosuch"} {
		if err := s.executeInternal(line); err == nil || !strings.Contains(err.Error(), pages) {
			t.Errorf("%s: error %v, want one that names the pages", line, err)
		}
	}
}
