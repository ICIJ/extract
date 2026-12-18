package org.icij.extract.extractor;

import org.icij.extract.document.DigestIdentifier;
import org.icij.extract.document.DocumentFactory;
import org.icij.extract.document.EmbeddedTikaDocument;
import org.icij.extract.document.TikaDocument;
import org.icij.extract.document.TikaDocumentSource;
import org.icij.spewer.Spewer;
import org.junit.Test;

import java.io.Reader;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.fest.assertions.Assertions.assertThat;

/**
 * An embed of a DOCX keeps the id Tika 3.3.0 gave it, at indexing and at lookup.
 * <p>
 * Tika 3.4.0 switched DOCX and PPTX to SAX extractors that visit the headers and footers before the body. A
 * non-inline embed referenced from several parts is extracted once, under the relationship id of the first part
 * visited, and that relationship id feeds the embed id and, through the parent id, the ids of everything below it.
 * <p>
 * ole_object_shared_by_header_and_body.docx is recursive_embedded.docx with header1.xml also pointing at its OLE
 * object: rId7 from the body, rId1 from the header.
 */
public class OfficeExtractorsRetroCompatibilityTest {
    private static final String SHARED_OLE_OBJECT_DOCX = "ole_object_shared_by_header_and_body.docx";
    private static final String TIKA_3_3_0 = "Apache Tika 3.3.0";

    private static final String OLE_OBJECT_ID_UNDER_TIKA_3_3_0 = "5c735750fefb945220420621e1fd4c8a4da6ea1928897e4652ebe62a9fe285aa";
    private static final String EMBED4_TXT_ID_UNDER_TIKA_3_3_0 = "42227bd17e881efcf0326142aa9d356ccc0fb17408be44d43bf4320356cccf34";

    private final DocumentFactory documentFactory =
            new DocumentFactory().withIdentifier(new DigestIdentifier("SHA-256", UTF_8));

    @Test
    public void test_an_ole_object_shared_by_header_and_body_is_indexed_with_its_tika_3_3_0_id() throws Exception {
        // With the SAX extractors the OLE object takes the header's rId1 and every id below it changes.
        assertThat(indexedEmbedIds(SHARED_OLE_OBJECT_DOCX))
                .contains(OLE_OBJECT_ID_UNDER_TIKA_3_3_0, EMBED4_TXT_ID_UNDER_TIKA_3_3_0);
    }

    @Test
    public void test_an_entry_below_an_ole_object_shared_by_header_and_body_indexed_with_tika_3_3_0_is_found_by_its_indexed_id() throws Exception {
        TikaDocument root = documentFactory.create(resource(SHARED_OLE_OBJECT_DOCX), TIKA_3_3_0);

        TikaDocumentSource source = embedExtractor().extract(root, EMBED4_TXT_ID_UNDER_TIKA_3_3_0);

        assertThat(new String(source.getContent(), UTF_8).strip()).isEqualTo("embed_4");
    }

    private List<String> indexedEmbedIds(String fileName) throws Exception {
        List<String> ids = new ArrayList<>();
        try (Extractor extractor = new Extractor(documentFactory)) {
            extractor.setDigester(digester());
            TikaDocument root = extractor.extract(resource(fileName));
            try (Reader reader = root.getReader()) {
                Spewer.toString(reader);
            }
            root.apply(document -> {
                if (document instanceof EmbeddedTikaDocument) {
                    ids.add(document.getId());
                }
            });
        }
        return ids;
    }

    private static EmbeddedDocumentExtractor embedExtractor() {
        return new EmbeddedDocumentExtractor(digester());
    }

    private static UpdatableDigester digester() {
        return new UpdatableDigester("prj", "SHA-256");
    }

    private Path resource(String fileName) throws Exception {
        return Paths.get(getClass().getResource("/documents/" + fileName).toURI());
    }
}
