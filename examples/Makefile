# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

ADOC := $(wildcard */*.adoc)
HTML := $(patsubst %.adoc,%.html,$(ADOC))
THEME := theme/ferrosa.css
OUTDIR := build

.PHONY: html clean test

html: $(ADOC) $(THEME) index.adoc
	@mkdir -p $(OUTDIR)
	@for f in $(ADOC); do \
		name=$$(basename $$f .adoc); \
		dir=$$(dirname $$f); \
		echo "Converting $$f -> $(OUTDIR)/$$name.html"; \
		asciidoctor -a reproducible -a 'source-highlighter!' -a stylesheet=$(THEME) -a linkcss -a stylesdir=. \
			-a docinfo=shared -a docinfodir=$$PWD \
			-D $(OUTDIR) -o $$name.html $$f; \
	done
	@echo "Converting index.adoc -> $(OUTDIR)/index.html"
	@asciidoctor -a reproducible -a 'source-highlighter!' -a stylesheet=$(THEME) -a linkcss -a stylesdir=. \
		-a docinfo=shared -a docinfodir=$$PWD \
		-D $(OUTDIR) -o index.html index.adoc
	@mkdir -p $(OUTDIR)/theme
	@cp $(THEME) $(OUTDIR)/theme/ferrosa.css
	@cp $(THEME) $(OUTDIR)/ferrosa.css

clean:
	rm -f $(OUTDIR)/*.html $(OUTDIR)/ferrosa.css $(OUTDIR)/theme/ferrosa.css

test:
	./test-examples.sh
