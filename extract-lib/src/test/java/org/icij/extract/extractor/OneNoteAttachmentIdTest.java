package org.icij.extract.extractor;

import org.apache.tika.metadata.Metadata;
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
 * An attachment of a OneNote document keeps the id Tika 3.3.0 gave it, at indexing and at lookup, with no
 * retro-compatibility involved.
 * <p>
 * Since Tika 3.4.0, OneNoteTreeWalker#handleEmbedded sets the gosid of the file node as the attachment's relationship
 * id, which feeds the embed id. A node referencing an attached file (FileDataStoreObjectReferenceFND) never carries a
 * gosid though: it stays nil, no relationship id is set, and the id is unchanged. If a later Tika gives these
 * attachments a relationship id, this test fails and a TikaCompatibility must undo it for documents indexed before.
 * <p>
 * testOneNoteEmbeddedWordDoc.one comes from the Apache Tika test documents: a note with a Word document and an image
 * attached, in the legacy revision store format that OneNoteTreeWalker reads.
 */
public class OneNoteAttachmentIdTest {
    private static final String ONENOTE_WITH_ATTACHMENTS = "testOneNoteEmbeddedWordDoc.one";
    private static final String TIKA_3_3_0 = "Apache Tika 3.3.0";
    private static final String DOCX_CONTENT_TYPE = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";

    private static final String WORD_DOC_ID_UNDER_TIKA_3_3_0 = "1feb02ffdb2412a1507c0de83d88eab6b00e70ac1814723229793fb972f2e468";
    private static final String IMAGE_ID_UNDER_TIKA_3_3_0 = "38d66f886cc2bb2ea1d95f69691adb86d9b7129a4a181ff4d1a0922f72684d17";

    private final DocumentFactory documentFactory =
            new DocumentFactory().withIdentifier(new DigestIdentifier("SHA-256", UTF_8));

    @Test
    public void test_the_attachments_of_a_onenote_document_are_indexed_with_their_tika_3_3_0_ids() throws Exception {
        assertThat(indexedEmbedIds(ONENOTE_WITH_ATTACHMENTS))
                .containsOnly(WORD_DOC_ID_UNDER_TIKA_3_3_0, IMAGE_ID_UNDER_TIKA_3_3_0);
    }

    @Test
    public void test_an_attachment_of_a_onenote_document_indexed_with_tika_3_3_0_is_found_by_its_indexed_id() throws Exception {
        TikaDocument root = documentFactory.create(resource(ONENOTE_WITH_ATTACHMENTS), TIKA_3_3_0);

        TikaDocumentSource source = embedExtractor().extract(root, WORD_DOC_ID_UNDER_TIKA_3_3_0);

        assertThat(source.metadata().get(Metadata.CONTENT_TYPE)).isEqualTo(DOCX_CONTENT_TYPE);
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
