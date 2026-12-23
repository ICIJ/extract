package org.icij.extract.extractor;

import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.microsoft.OfficeParserConfig;

/**
 * Keeps Tika's classic DOM extractors for DOCX and PPTX, the default up to Tika 3.3.0.
 * <p>
 * Tika 3.4.0 made the SAX extractors the default. They visit the headers and footers before the body, so a
 * non-inline embed referenced from several parts is extracted under another relationship id, which changes its id
 * and, through the parent id, the id of everything below it. Indexing and lookup must both go through
 * {@link #useDomExtractors}, otherwise they compute different ids for the same embed.
 */
final class OfficeExtractors {
    private OfficeExtractors() {}

    static void useDomExtractors(final ParseContext context) {
        context.set(OfficeParserConfig.class, domExtractorsConfig());
    }

    private static OfficeParserConfig domExtractorsConfig() {
        final OfficeParserConfig config = new OfficeParserConfig();
        config.setUseSAXDocxExtractor(false);
        config.setUseSAXPptxExtractor(false);
        return config;
    }
}
