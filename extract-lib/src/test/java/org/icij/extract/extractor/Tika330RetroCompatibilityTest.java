package org.icij.extract.extractor;

import org.apache.tika.Tika;
import org.apache.tika.parser.digestutils.CommonsDigester;
import org.icij.extract.document.DigestIdentifier;
import org.icij.extract.document.DocumentFactory;
import org.icij.extract.document.TikaDocument;
import org.icij.extract.document.TikaDocumentSource;
import org.junit.Test;

import java.nio.charset.Charset;
import java.nio.file.Path;
import java.nio.file.Paths;

import static org.fest.assertions.Assertions.assertThat;

/**
 * An entry below compressed files keeps resolving to the id it was indexed with, whether it was indexed before or
 * since Tika 3.4.0 stopped keeping the folders in the names it derives for decompressed entries.
 * <p>
 * compressed_in_folder.zip holds, under dir/:
 * <ul>
 *   <li>anon.tgz: one nameless gzip over a tar holding inner/anon.txt</li>
 *   <li>double.txt.gz.bz2: a bzip2 over a nameless gzip, so two names derived in a row</li>
 *   <li>nested.tgz: a nameless gzip over a tar holding inner/deep.txt.gz.bz2, so a folder coming from the tar
 *   and two more names derived in a row below it</li>
 *   <li>named.txt.gz: a gzip whose header carries "named.txt", so Tika never derives its name</li>
 * </ul>
 */
public class Tika330RetroCompatibilityTest {
    private static final String TIKA_3_3_0 = "Apache Tika 3.3.0";
    private static final String CURRENT_TIKA = Tika.getString();
    private static final String COMPRESSED_IN_FOLDER = "compressed_in_folder.zip";
    private static final String EMBEDDED_WITH_DUPLICATE = "embedded_with_duplicate.tgz";

    private static final String ANON_TXT_ID_UNDER_TIKA_3_3_0 = "5b00513b677c841ee6413e99f4b5f52e48157eb288c6efe65cd8d196773a1736";
    private static final String DOUBLE_TXT_ID_UNDER_TIKA_3_3_0 = "e1bba760526aefba325a1fc9fe28415abe549ab1b0ec7e88ba53a4e7eb94b477";
    private static final String DEEP_TXT_ID_UNDER_TIKA_3_3_0 = "37862646aef8a1efecb0335be0a9519d0b35b5b09a7bdd4086f7d1bfbfde2b47";
    private static final String LEVEL2_FILE_TXT_ID_UNDER_TIKA_3_3_0 = "2519f5fc76b8e243c8b0ae42cbee55afd3b0c0ffe67d31a5a8f2a9b13f2998e8";

    private static final String ANON_TXT_ID_SINCE_TIKA_3_4_0 = "14af0f8d591bbc960ec112f704676efcbcf7b04d7da67eda2a97ab12158af59a";
    private static final String DOUBLE_TXT_ID_SINCE_TIKA_3_4_0 = "43ced48b4deea2d9da6128d7b48b52197b966f309e069d89a92f09a5123dc501";
    private static final String DEEP_TXT_ID_SINCE_TIKA_3_4_0 = "fd19155f50dafc5021d5627c24caff9a0384f571c37f4cf2c8ac960ee0ae6a4f";

    private static final String NAMED_TXT_ID = "b45796f553404893d136a389ed1507ba00674059127d96b585188003eb7cc80b";

    private final DocumentFactory documentFactory =
            new DocumentFactory().withIdentifier(new DigestIdentifier("SHA-256", Charset.defaultCharset()));

    @Test
    public void test_entries_below_nameless_compressed_files_indexed_with_tika_3_3_0_are_found_by_their_indexed_ids() throws Exception {
        assertThat(contentOfEntry(COMPRESSED_IN_FOLDER, TIKA_3_3_0, ANON_TXT_ID_UNDER_TIKA_3_3_0)).isEqualTo("anonymous content");
        // Tika 3.3.0 derived the gzip entry's name from the bzip2 entry's name as it computed it then, folders
        // included, so the current name of the bzip2 entry is not enough to rebuild it.
        assertThat(contentOfEntry(COMPRESSED_IN_FOLDER, TIKA_3_3_0, DOUBLE_TXT_ID_UNDER_TIKA_3_3_0)).isEqualTo("double content");
        assertThat(contentOfEntry(COMPRESSED_IN_FOLDER, TIKA_3_3_0, DEEP_TXT_ID_UNDER_TIKA_3_3_0)).isEqualTo("deep content");
    }

    @Test
    public void test_entries_below_nameless_compressed_files_indexed_with_the_current_tika_are_found_by_their_new_ids() throws Exception {
        assertThat(contentOfEntry(COMPRESSED_IN_FOLDER, CURRENT_TIKA, ANON_TXT_ID_SINCE_TIKA_3_4_0)).isEqualTo("anonymous content");
        assertThat(contentOfEntry(COMPRESSED_IN_FOLDER, CURRENT_TIKA, DOUBLE_TXT_ID_SINCE_TIKA_3_4_0)).isEqualTo("double content");
        assertThat(contentOfEntry(COMPRESSED_IN_FOLDER, CURRENT_TIKA, DEEP_TXT_ID_SINCE_TIKA_3_4_0)).isEqualTo("deep content");
    }

    @Test
    public void test_an_entry_of_a_gzip_carrying_its_file_name_keeps_its_id_whatever_the_indexing_version() throws Exception {
        // The gzip header names the entry, so Tika never derived it from the parent: no legacy name applies.
        assertThat(contentOfEntry(COMPRESSED_IN_FOLDER, TIKA_3_3_0, NAMED_TXT_ID)).isEqualTo("named content");
        assertThat(contentOfEntry(COMPRESSED_IN_FOLDER, CURRENT_TIKA, NAMED_TXT_ID)).isEqualTo("named content");
    }

    @Test
    public void test_an_entry_below_a_tgz_nested_in_a_folder_indexed_with_tika_3_3_0_is_found_by_its_indexed_id() throws Exception {
        assertThat(contentOfEntry(EMBEDDED_WITH_DUPLICATE, TIKA_3_3_0, LEVEL2_FILE_TXT_ID_UNDER_TIKA_3_3_0)).isEqualTo("level2");
    }

    private String contentOfEntry(String fileName, String indexingTikaVersion, String id) throws Exception {
        TikaDocument root = documentFactory.create(resource(fileName), indexingTikaVersion);
        TikaDocumentSource source = extractor().extract(root, id);
        return new String(source.getContent()).strip();
    }

    private static EmbeddedDocumentExtractor extractor() {
        CommonsDigester digester = new CommonsDigester(20 * 1024 * 1024, CommonsDigester.DigestAlgorithm.SHA256.toString());
        return new EmbeddedDocumentExtractor(digester, "SHA-256", null, false);
    }

    private Path resource(String fileName) throws Exception {
        return Paths.get(getClass().getResource("/documents/" + fileName).toURI());
    }
}
